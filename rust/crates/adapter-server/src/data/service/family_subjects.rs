//! An issuance-bounded family scan and the receiving member exchanges.

use rtdb_value::tenant::TenantMember;
use rtdb_adapter_api::evidence::edep;
use std::{num::NonZeroU32, sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_adapter_api::{evidence::member_read, typed};
use rtdb_cell::pool_reads::FamilyRoster;
use rtdb_database::{
    feeds::AdapterReadGrant,
    serving::{FamilySubjectGrant, MemberRead, MemberSubjectPosition, MemberSubjectWork, HostedDatabase},
};
use rtdb_grpc::{admission::PublicCall, origin::RequestOrigin};
use rtdb_trust::trust_roots::AdmittedCapability;
use rtdb_typed::{
    erase::binding::{BoundUnit, SubjectScan},
    filter::Predicate,
    model::MAX_KEY_BYTES,
    query::effective_limit,
    read::SubjectCandidatePosition,
};
use rtdb_value::{
    error::{Kind, NotFoundKind},
    labels::{ProtectedRowUnreadable, ReaderScope},
    names::PoolName,
};
use sha2::{Digest, Sha256};

use super::*;
use crate::data::adapter::{FamilyMemberRouting, FamilyMemberTarget};

mod descendant;
mod ingress;
pub(super) use ingress::FamilyRelay;

pub(super) const FEATURE: &str = "typed.family-subject-hits";
const MAX_TIME: Duration = Duration::from_secs(30);
const DEFAULT_SKEW_CEIL: Duration = Duration::from_secs(5);
const COORDINATE_BYTES: usize = 24;
const MAX_MEMBERS: usize = ((1 << 20) - 6 * MAX_KEY_BYTES) / COORDINATE_BYTES;

fn invalid_cursor() -> Status {
    invalid_request_status("Invalid family subject cursor")
}

fn require_hit_support(metadata: &MetadataMap) -> Result<(), Status> {
    let supports_hits = metadata.get_all(super::REQUIRE_FEATURES).iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|names| names.split(',').map(str::trim))
        .any(|feature| feature == FEATURE);
    if !supports_hits {
        return Err(unsupported_status(FEATURE, "Family reads require a client that accepts binding hits"));
    }
    Ok(())
}

struct Cursor {
    members: Vec<(DatabaseId, u64)>,
    intaken: usize,
    current: usize,
    position: Option<proto::FamilyMemberPosition>,
}

enum Progress {
    Discover(FamilyRoster),
    Read(Cursor),
}

impl Progress {
    fn encode(&self, context: &[u8; 32]) -> Result<Vec<u8>, Status> {
        let mut bytes = context.to_vec();
        match self {
            Self::Discover(roster) => {
                bytes.push(0);
                bytes.extend(roster.encode().map_err(member_error)?);
            }
            Self::Read(cursor) => {
                bytes.push(1);
                cursor.encode(&mut bytes);
            }
        }
        Ok(bytes)
    }

    fn decode(bytes: &[u8], context: &[u8; 32], root: DatabaseId) -> Option<Self> {
        let (found, bytes) = bytes.split_first_chunk::<32>()?;
        if found != context { return None; }
        let (phase, payload) = bytes.split_first()?;
        match phase {
            0 => FamilyRoster::decode(payload, root).map(Self::Discover),
            1 => Cursor::decode(payload).map(Self::Read),
            _ => None,
        }
    }
}

impl Cursor {
    fn encode(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&(self.members.len() as u32).to_be_bytes());
        bytes.extend_from_slice(&(self.intaken as u32).to_be_bytes());
        bytes.extend_from_slice(&(self.current as u32).to_be_bytes());
        for (database, position) in &self.members {
            bytes.extend_from_slice(&database.0);
            bytes.extend_from_slice(&position.to_be_bytes());
        }
        if let Some(position) = &self.position {
            position
                .encode(bytes)
                .expect("a Vec has capacity for a member position");
        }
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let (count, bytes) = bytes.split_first_chunk::<4>()?;
        let (intaken, bytes) = bytes.split_first_chunk::<4>()?;
        let (current, bytes) = bytes.split_first_chunk::<4>()?;
        let count = u32::from_be_bytes(*count) as usize;
        let intaken = u32::from_be_bytes(*intaken) as usize;
        let current = u32::from_be_bytes(*current) as usize;
        if count > MAX_MEMBERS || intaken > count || current > count
            || intaken < count && current != 0
        {
            return None;
        }
        let (entries, position) = bytes.split_at_checked(count.checked_mul(COORDINATE_BYTES)?)?;
        let members = entries
            .chunks_exact(COORDINATE_BYTES)
            .map(|entry| {
                (
                    DatabaseId(entry[..16].try_into().unwrap()),
                    u64::from_be_bytes(entry[16..].try_into().unwrap()),
                )
            })
            .collect::<Vec<_>>();
        if !members.windows(2).all(|pair| pair[0].0 < pair[1].0) {
            return None;
        }
        let position = if position.is_empty() {
            None
        } else {
            if intaken != count || current == count { return None; }
            let position = proto::FamilyMemberPosition::decode(position).ok()?;
            member_position(position.clone()).ok()?;
            Some(position)
        };
        Some(Self {
            members,
            intaken,
            current,
            position,
        })
    }

    fn advance(&mut self, position: Option<proto::FamilyMemberPosition>) {
        if position.is_none() {
            self.current += 1;
        }
        self.position = position;
    }
}

struct Selection {
    routes: Predicate,
    subject: [u8; 32],
    limit: u32,
    work: proto::WorkBudget,
}

impl Selection {
    fn open(request: &proto::ReadRequest) -> Result<(Self, &[u8]), Status> {
        let [query] = request.queries.as_slice() else {
            return Err(invalid_request_status(
                "A family subject scan is the only query in its Read",
            ));
        };
        let Some(proto::query::Shape::FamilySubjects(scan)) = &query.shape else {
            return Err(invalid_request_status(
                "This read does not select family subjects",
            ));
        };
        if request.selector.is_some()
            || request.writer_epoch.is_some()
            || request.require_cut_evidence
            || request.seal_evidence != 0
            || query.staged.is_some()
            || query.section_after.is_some()
        {
            return Err(invalid_request_status(
                "A family subject scan requires an unscoped head Read",
            ));
        }
        let routes = typed::predicate(query.predicate.as_ref())?;
        if !SubjectScan::selects_routes(&routes) {
            return Err(invalid_request_status(
                "Select exact routes or route families of sys.unit_bindings",
            ));
        }
        let subject = scan
            .subject
            .as_ref()
            .try_into()
            .map_err(|_| invalid_request_status("A binding subject is 32 bytes"))?;
        let work = scan.work_budget.as_ref().filter(|work| work.member_visits > 0 && work.rows_scanned > 0)
            .cloned().ok_or_else(|| invalid_request_status("A family subject scan requires positive work limits"))?;
        Ok((
            Self {
                routes,
                subject,
                limit: scan.limit,
                work,
            },
            &scan.after,
        ))
    }

    fn check_member_reply(
        &self,
        reply: &proto::FamilyMemberPageReply,
        member: DatabaseId,
        ceiling: Option<u64>,
        rows: u32,
        position: Option<&proto::FamilyMemberPosition>,
    ) -> Result<(), Status> {
        if reply.member_database_id.as_ref() != member.0.as_slice()
            || ceiling.is_some_and(|at| reply.ceiling != at)
            || reply.rows_scanned > rows
            || reply.hits.len() > reply.rows_scanned as usize
            || rows == 0 && reply.next.is_some()
            || reply.next.as_ref().is_some_and(|next| {
                position == Some(next) || member_position(next.clone()).is_err()
            })
            || reply.hits.len() > effective_limit(self.limit)
            || reply.hits.iter().any(|hit| {
                hit.member_database_id != reply.member_database_id
                    || hit.place.is_empty()
                    || hit.place.len() > MAX_KEY_BYTES
                    || hit.label != hit.place
                    || !self.routes.admits_place(&hit.place)
                    || BoundUnit::from_bytes(&hit.unit).is_none()
            })
        {
            return Err(incomplete());
        }
        Ok(())
    }
}

fn member_position(position: proto::FamilyMemberPosition) -> Result<MemberSubjectPosition, Status> {
    if position.table > 1 || position.suffix.len() > 4 * MAX_KEY_BYTES
        || position.place.len() > MAX_KEY_BYTES
        || !position.suffix.is_empty() && position.place.is_empty()
    {
        return Err(invalid_cursor());
    }
    let after = (!position.place.is_empty()).then(|| SubjectCandidatePosition {
        suffix: position.suffix.to_vec(),
        place: position.place.to_vec(),
    });
    Ok(MemberSubjectPosition { table: position.table, part: position.part, after })
}

fn wire_position(position: MemberSubjectPosition) -> proto::FamilyMemberPosition {
    let (suffix, place) = position.after.map_or_else(Default::default, |after| (after.suffix.into(), after.place.into()));
    proto::FamilyMemberPosition { table: position.table, part: position.part, suffix, place }
}

enum MemberAuthority<'a> {
    Delegated {
        capability: AdmittedCapability,
        account: Option<&'a str>,
        delegation: member_read::VerifiedDelegation,
    },
    Client {
        capability: &'a AdmittedCapability,
        member: Option<TenantMember<'a>>,
        root: DatabaseId,
        root_name: Option<String>,
        home: PoolName,
    },
}

impl MemberAuthority<'_> {
    fn capability(&self) -> &AdmittedCapability {
        match self {
            Self::Delegated { capability, .. } => capability,
            Self::Client { capability, .. } => capability,
        }
    }

    fn tenant_member(&self) -> Option<TenantMember<'_>> {
        match self {
            Self::Client { member, .. } => *member,
            Self::Delegated { account: Some(_), .. } => None,
            Self::Delegated { capability, account: None, .. } =>
                capability.tenant_member_key().map(|key_digest| TenantMember::CapabilityKey {
                    cell: capability.cell(),
                    key_digest,
                }),
        }
    }
}

struct OwnerGrant<'a> {
    authority: MemberAuthority<'a>,
    routing: &'a dyn FamilyMemberRouting,
    wall: &'a dyn rtdb_effects::WallClock,
    member: DatabaseId,
    skew_ceil_micros: i64,
}

#[async_trait::async_trait]
impl FamilySubjectGrant for OwnerGrant<'_> {
    fn reader_scope(&self) -> ReaderScope {
        self.authority.capability().reader_scope()
    }

    fn mark_principal(&self) -> Option<[u8; 32]> {
        Some(self.authority.capability().subject_key())
    }

    async fn check(&self) -> rtdb_value::error::Result<()> {
        let capability = self.authority.capability();
        let account = self.authority.tenant_member();
        if let MemberAuthority::Client { root, root_name, home, .. } = &self.authority {
            self.routing.admit_routed_family(*root, root_name.as_deref(), self.member, home, account, capability.coverage()).await?;
        }
        self.routing.admit_family_member(self.member, account, capability.coverage()).await?;
        let now = self.wall.now();
        if let MemberAuthority::Delegated { delegation, .. } = &self.authority {
            delegation.require_live(now.as_micros(), self.skew_ceil_micros)?;
        }
        capability.check(now)
    }
}

enum Delivery {
    Local(AdapterReadGrant),
    Relayed(DeliveryCutoff),
}

impl Delivery {
    fn cutoff(&self) -> Option<DeliveryCutoff> {
        match self {
            Self::Local(grant) => grant.transport().transport_deadline(),
            Self::Relayed(cutoff) => Some(cutoff.clone()),
        }
    }

    fn handoff(
        self,
        egress: &ConnectionEgress,
        cutoff: Option<DeliveryCutoff>,
    ) -> Result<(), Status> {
        match self {
            Self::Local(grant) => super::handoff(egress, grant.into_transport(), cutoff),
            Self::Relayed(relay) => {
                let cutoff = cutoff.map_or_else(|| relay.clone(), |cutoff| cutoff.earlier(&relay));
                egress.restrict(cutoff).map_err(|_| relay_read_deadline())
            }
        }
    }
}

struct MemberPage<R = proto::FamilyMemberPageReply> {
    reply: R,
    delivery: Delivery,
}

fn member_error(error: Anomaly) -> Status {
    use rtdb_adapter_protocol::status::reason_for_anomaly;
    let reason = match error.kind {
        Kind::NotFound(NotFoundKind::CutRetired) => {
            Reason::BasisRetired(proto::refusal::BasisRetired {
                cause: proto::refusal::RetiredCause::Floor.into(),
                floor: error.context.get("floor").and_then(|floor| floor.as_u64()),
                guard_index: None,
            })
        }
        Kind::Forbidden(_) => Reason::ProtectedRowUnreadable(proto::Empty {}),
        Kind::NotFound(_) | Kind::Route(_) | Kind::Unavailable(_) => {
            Reason::Busy(proto::refusal::Busy {
                code: rtdb_database::errors::incomplete_family_member("A family member is incomplete").code.name.to_owned(),
            })
        }
        _ => reason_for_anomaly(&error),
    };
    status_from_refusal(
        proto::Refusal::new(reason, RefusalEffect::NotApplied),
        "The family subject scan was refused",
    )
}

fn protected() -> Status {
    member_error(ProtectedRowUnreadable.into())
}

fn incomplete() -> Status {
    member_error(rtdb_database::errors::incomplete_family_member("A family member is incomplete"))
}

fn timeout(metadata: &MetadataMap) -> Duration {
    let Some(value) = metadata
        .get("grpc-timeout")
        .and_then(|value| value.to_str().ok())
    else {
        return MAX_TIME;
    };
    let Some((unit, amount)) = value.as_bytes().split_last() else {
        return MAX_TIME;
    };
    let Some(amount) = std::str::from_utf8(amount)
        .ok()
        .and_then(|number| number.parse::<u64>().ok())
    else {
        return MAX_TIME;
    };
    let duration = match unit {
        b'H' => Duration::from_secs(amount.saturating_mul(3600)),
        b'M' => Duration::from_secs(amount.saturating_mul(60)),
        b'S' => Duration::from_secs(amount),
        b'm' => Duration::from_millis(amount),
        b'u' => Duration::from_micros(amount),
        b'n' => Duration::from_nanos(amount),
        _ => MAX_TIME,
    };
    duration.min(MAX_TIME)
}

impl DataService {
    pub(super) fn family_member_routing(&self) -> Option<&dyn FamilyMemberRouting> {
        self.ingress()
            .and_then(|ingress| ingress.family_member_routing())
            .filter(|_| self.0.chains.is_some())
    }

    pub(super) async fn family_subject_read(
        &self,
        admitted: Admitted,
        metadata: MetadataMap,
        body: proto::ReadRequest,
        egress: Arc<ConnectionEgress>,
        charged: Arc<MemoryReservation>,
        report: &ReadReport,
        mut relay: Option<FamilyRelay>,
    ) -> Result<Response<Replies<proto::ReadReply>>, Status> {
        require_hit_support(&metadata)?;
        let routing = self
            .family_member_routing()
            .ok_or_else(|| unsupported_status(FEATURE, "Family reads require a pool member"))?;
        let (selection, after) = Selection::open(&body)?;
        let capability = admitted.principal().capability().ok_or_else(protected)?;
        self.admit(&admitted, &body.database, Right::Read)?;
        let grant = metadata
            .get(rtdb_auth::CAPABILITY_CHAIN_HEADER)
            .ok_or_else(protected)?
            .as_encoded_bytes();
        let account = admitted.principal().user_id();
        let mut principal = capability.subject_key().to_vec();
        if let Some(account) = account {
            principal.extend_from_slice(account.as_bytes());
        }
        let not_after = self
            .0
            .wall
            .now()
            .saturating_add(timeout(&metadata))
            .as_micros();
        let request_digest = member_read::request_digest(&body);
        let (root, tokens) = routing
            .family_root(&body.database, admitted.principal().tenant_member(), capability)
            .await
            .map_err(member_error)?;
        if let Some(id) = &body.database_id {
            rtdb_adapter_protocol::database::admit(root, id).map_err(read_index_refusal)?;
        }
        routing
            .admit_family_member(root, admitted.principal().tenant_member(), capability.coverage())
            .await
            .map_err(member_error)?;

        let mut context_input = body.clone();
        let Some(proto::query::Shape::FamilySubjects(shape)) = &mut context_input.queries[0].shape
        else {
            unreachable!()
        };
        shape.after.clear();
        shape.work_budget = None;
        let mut context = Sha256::new_with_prefix(b"rtdb.read/family-subjects/context/v2\0");
        context.update(member_read::request_digest(&context_input));
        context.update(admitted.principal().receipt_namespace().into_bytes());
        context.update(capability.pool().as_str().as_bytes());
        let context = context.finalize().into();
        let mut run_member = async |member: DatabaseId, ceiling, rows_scanned, position: Option<proto::FamilyMemberPosition>| {
            let pool = routing.family_member_pool(member).await.map_err(member_error)?;
            if &pool != capability.pool() {
                let relay = relay.as_mut().ok_or_else(|| {
                    unsupported_status(FAMILY_RELAY_FEATURE, "Cross-pool family reads require cell ingress")
                })?;
                let request = proto::FamilyMemberPageRequest {
                    delegation: None,
                    query: None,
                    ceiling,
                    rows_scanned,
                    position: position.clone(),
                    routed: Some(proto::RoutedFamilyMember {
                        root: to_wire(root),
                        member: to_wire(member),
                        authorized_pool: capability.pool().as_str().to_owned(),
                    }),
                };
                let result = relay.read(pool, request).await?;
                let reply = result.page.ok_or_else(incomplete)?;
                selection.check_member_reply(&reply, member, ceiling, rows_scanned, position.as_ref())?;
                let cutoff = self.member_cutoff(result.answer_deadline_nanos)?;
                return Ok(MemberPage { reply, delivery: Delivery::Relayed(cutoff) });
            }
            let signer = capability.pool_signer().ok_or_else(incomplete)?;
            let mut delegation = proto::MemberReadDelegation {
                principal: Bytes::copy_from_slice(&principal),
                grant_chain: Bytes::copy_from_slice(grant),
                request_digest: Bytes::copy_from_slice(&request_digest),
                member: Bytes::copy_from_slice(&member.0),
                not_after,
                signature: Bytes::new(),
            };
            member_read::seal(
                &mut delegation,
                capability.cell().as_str(),
                capability.pool().as_str(),
                &signer,
            ).map_err(member_error)?;
            let request = proto::FamilyMemberPageRequest {
                delegation: Some(delegation),
                query: Some(body.clone()),
                ceiling,
                rows_scanned,
                position,
                routed: None,
            };
            self.read_family_member(routing, request, &selection, admitted.origin(), None, admitted.cancellation())
                .await
        };

        let mut selected = None;
        let mut visits = selection.work.member_visits.min(256);
        let mut rows = selection.work.rows_scanned.min(rtdb_typed::read::SECTION_PAGE_WORK as u32);
        let mut progress = if after.is_empty() {
            Progress::Discover(FamilyRoster::new(root))
        } else {
            let payload = tokens.open_family_subject_cursor(after).await.map_err(|_| invalid_cursor())?;
            Progress::decode(&payload, &context, root).ok_or_else(invalid_cursor)?
        };
        if let Progress::Discover(roster) = &mut progress
            && let Some(members) = routing.family_members(roster, &mut visits, MAX_MEMBERS).await.map_err(member_error)?
        {
            progress = Progress::Read(Cursor { members: members.into_iter().map(|member| (member, 0)).collect(),
                intaken: 0, current: 0, position: None });
        }
        let complete = match &mut progress {
            Progress::Discover(_) => false,
            Progress::Read(cursor) => {
                while visits > 0 && let Some((member, ceiling)) = cursor.members.get_mut(cursor.intaken) {
                    visits -= 1;
                    let page = run_member(*member, None, 0, None).await?;
                    *ceiling = page.reply.ceiling;
                    super::observe_wire_edep(report, page.reply.edep_evidence.as_ref(), None)?;
                    cursor.intaken += 1;
                }
                while visits > 0 && rows > 0 && let Some(&(member, ceiling)) = cursor.members.get(cursor.current) {
                    visits -= 1;
                    let position = cursor.position.take();
                    let page = run_member(member, Some(ceiling), rows, position.clone()).await?;
                    selection.check_member_reply(&page.reply, member, Some(ceiling), rows, position.as_ref())?;
                    super::observe_wire_edep(report, page.reply.edep_evidence.as_ref(), None)?;
                    rows -= page.reply.rows_scanned;
                    cursor.advance(page.reply.next.clone());
                    if !page.reply.hits.is_empty() {
                        selected = Some(page);
                        break;
                    }
                }
                cursor.current == cursor.members.len() && visits > 0 && rows > 0
            }
        };
        capability.check(self.0.wall.now()).map_err(member_error)?;
        let next = if !complete {
            tokens
                .seal_family_subject_cursor(&progress.encode(&context)?)
                .await
                .map_err(member_error)?
                .into()
        } else {
            Bytes::new()
        };
        let (hits, delivery) = selected.map_or_else(
            || (Vec::new(), None),
            |page| (page.reply.hits, Some(page.delivery)),
        );
        let cutoff = routed_answer_cutoff(
            delivery.as_ref().and_then(Delivery::cutoff),
            true,
            Arc::clone(&self.0.monotonic),
            Arc::clone(&self.0.wall),
        );
        let reply = proto::ReadReply {
            database_id: to_wire(root),
            outcome: Some(proto::read_reply::Outcome::Page(proto::ReadPage {
                complete: next.is_empty(),
                edep_evidence: {
                    let observed = report.evidence();
                    edep::encode(observed.cover, edep::Opening::from_placed(observed.placed))
                        .map_err(super::member_edep_status)?
                },
                answers: vec![proto::Answer {
                    answer: Some(proto::answer::Answer::FamilySubjects(
                        proto::answer::FamilySubjectPage { hits, next },
                    )),
                    ..Default::default()
                }],
                ..Default::default()
            })),
        };
        let wire_cutoff = admitted.routed_delivery().then(|| cutoff.clone()).flatten();
        let mut response = Response::new(Box::pin(async_stream::try_stream! {
            let _charged = charged;
            if let Some(delivery) = delivery {
                delivery.handoff(&egress, cutoff)?;
            }
            yield reply;
        }) as Replies<proto::ReadReply>);
        if let Some(cutoff) = wire_cutoff {
            set_cutoff(response.metadata_mut(), &cutoff)?;
        }
        Ok(response)
    }

    async fn member_authority<'a>(
        &self,
        delegation: &'a proto::MemberReadDelegation,
        request_digest: [u8; 32],
        member: DatabaseId,
        needed: Right,
    ) -> Result<MemberAuthority<'a>, Status> {
        let (key, account) = delegation
            .principal
            .split_first_chunk::<32>()
            .ok_or_else(protected)?;
        let account = if account.is_empty() {
            None
        } else {
            Some(std::str::from_utf8(account).map_err(|_| protected())?)
        };
        let chains = self.0.chains.as_ref().ok_or_else(protected)?;
        let (chain, roots) = chains
            .member_grant_roots(&delegation.grant_chain)
            .await
            .map_err(member_error)?;
        let pool = self.ingress().ok_or_else(protected)?.pool();
        let now = self.0.wall.now();
        let slot = roots
            .pool_signer_slot()
            .map_err(member_error)?
            .ok_or_else(incomplete)?;
        let delegation = member_read::verify(
            delegation,
            request_digest,
            member.0,
            chain.cell().as_str(),
            pool,
            &slot,
        )
        .map_err(member_error)?;
        let capability = roots.admit(&chain, *key, now).map_err(member_error)?;
        if capability.pool().as_str() != pool || !capability.rights().contains(needed) {
            return Err(protected());
        }
        Ok(MemberAuthority::Delegated {
            capability,
            account,
            delegation,
        })
    }

    fn client_member_authority<'a>(
        &self, routed: &proto::RoutedFamilyMember, admitted: &'a Admitted, needed: Right,
        query: Option<&proto::ReadRequest>,
    ) -> Result<(DatabaseId, MemberAuthority<'a>), Status> {
        let root = DatabaseId::from_slice(&routed.root).ok_or_else(protected)?;
        let member = DatabaseId::from_slice(&routed.member).ok_or_else(protected)?;
        let home = PoolName::try_from(routed.authorized_pool.clone()).map_err(|_| protected())?;
        let origin = admitted.origin();
        let principal = admitted.principal();
        let capability = principal.capability().ok_or_else(protected)?;
        let local = self.ingress().ok_or_else(protected)?.pool();
        if !matches!(capability.root(), rtdb_trust::capability::RootRef::Operator(_))
            || capability.pool().as_str() != local
            || !capability.rights().contains(needed)
            || origin.proof.key() != Some(capability.subject_key())
            || (!origin.relayed && origin.authorized_pool.as_ref() != Some(&home))
            || query.and_then(|query| query.database_id.as_ref()).is_some_and(|id| id.as_ref() != root.0.as_slice())
        {
            return Err(protected());
        }
        let root_name = query.map(|query| query.database.clone());
        Ok((member, MemberAuthority::Client { capability, member: principal.tenant_member(), root, root_name, home }))
    }

    async fn read_family_member(
        &self,
        routing: &dyn FamilyMemberRouting,
        request: proto::FamilyMemberPageRequest,
        selection: &Selection,
        origin: RequestOrigin,
        client: Option<(&Admitted, MetadataMap)>,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> Result<MemberPage, Status> {
        let query = request.query.as_ref().ok_or_else(protected)?;
        let (member, authority) = match (&request.delegation, &request.routed, client.as_ref()) {
            (Some(delegation), None, None) => {
                let member = DatabaseId::from_slice(&delegation.member).ok_or_else(protected)?;
                let authority = self.member_authority(delegation, member_read::request_digest(query), member, Right::Read).await?;
                (member, authority)
            }
            (None, Some(routed), Some((admitted, _))) => self.client_member_authority(routed, admitted, Right::Read, Some(query))?,
            _ => return Err(protected()),
        };
        let routed = origin.relayed;
        let (target, authority) = self.authorized_member(routing, member, authority, origin).await?;
        let rows_scanned = request.rows_scanned;
        let position = request.position.clone();
        if rows_scanned > selection.work.rows_scanned {
            return Err(invalid_request_status("The member page exceeds the delegated scan's row budget"));
        }
        let work = match (request.ceiling, NonZeroU32::new(rows_scanned), request.position.clone()) {
            (None, None, None) => MemberSubjectWork::Intake,
            (Some(ceiling), Some(rows), position) => MemberSubjectWork::Scan {
                ceiling, rows, position: position.map(member_position).transpose()?.unwrap_or_default(),
            },
            _ => return Err(invalid_request_status("A member scan requires its intake ceiling and a row budget")),
        };
        match target {
            FamilyMemberTarget::Writer(WriterTarget::Peer(peer)) if !routed => {
                let mut peer = self.relay(peer).await.map_err(|_| incomplete())?;
                let ceiling = request.ceiling;
                let metadata = client.map(|(_, metadata)| metadata).unwrap_or_default();
                let request = Request::from_parts(metadata, Default::default(), request);
                let response = peer.family_member_page(request).await.map_err(|error| {
                    if error.code() == tonic::Code::Unavailable
                        || error.code() == tonic::Code::Unknown
                    {
                        incomplete()
                    } else {
                        error
                    }
                })?;
                let cutoff = self.member_response_cutoff(response.metadata())?;
                let reply = response.into_inner();
                selection.check_member_reply(&reply, member, ceiling, rows_scanned, position.as_ref())?;
                Ok(MemberPage {
                    reply,
                    delivery: Delivery::Relayed(cutoff),
                })
            }
            FamilyMemberTarget::Writer(WriterTarget::Local {
                catalog,
                hold: _hold,
            }) => {
                let attachment = self.0.catalog.serving(&catalog).map_err(|_| incomplete())?;
                if attachment.placed().database_id() != member.0 {
                    return Err(protected());
                }
                let page = self
                    .local_family_subject_page(
                        attachment.placed(),
                        MemberRead::Writer,
                        &authority,
                        selection,
                        work,
                        cancellation,
                    )
                    .await?;
                attachment
                    .placed()
                    .authorize_provisioned(authority.authority.tenant_member())
                    .map_err(member_error)?;
                self.0
                    .catalog
                    .require_current(&attachment)
                    .map_err(|_| incomplete())?;
                authority.check().await.map_err(member_error)?;
                Ok(page)
            }
            FamilyMemberTarget::Dormant(database) if !routed => {
                if database.database_id() != member.0 {
                    return Err(protected());
                }
                let page = self
                    .local_family_subject_page(
                        &database,
                        MemberRead::Dormant,
                        &authority,
                        selection,
                        work,
                        cancellation,
                    )
                    .await?;
                authority.check().await.map_err(member_error)?;
                Ok(page)
            }
            _ => Err(incomplete()),
        }
    }

    async fn authorized_member<'a>(
        &'a self,
        routing: &'a dyn FamilyMemberRouting,
        member: DatabaseId,
        authority: MemberAuthority<'a>,
        origin: RequestOrigin,
    ) -> Result<(FamilyMemberTarget, OwnerGrant<'a>), Status> {
        let skew_ceil_micros = if matches!(&authority, MemberAuthority::Delegated { .. }) {
            routing.admit_family_member(member, authority.tenant_member(), authority.capability().coverage()).await.map_err(member_error)?;
            let skew_ceil = routing.member_read_skew(member).await.map_err(member_error)?.unwrap_or(DEFAULT_SKEW_CEIL);
            i64::try_from(skew_ceil.as_micros()).map_err(|_| incomplete())?
        } else {
            0
        };
        let authority = OwnerGrant { authority, routing, wall: self.0.wall.as_ref(), member, skew_ceil_micros };
        authority.check().await.map_err(member_error)?;
        let target = routing.family_member_target(member, origin).await.map_err(member_error)?;
        Ok((target, authority))
    }

    fn member_cutoff(&self, deadline: u64) -> Result<DeliveryCutoff, Status> {
        DeliveryCutoff::from_wire_nanos(deadline, Arc::clone(&self.0.monotonic), Arc::clone(&self.0.wall))
            .ok_or_else(relay_read_deadline)
    }

    fn member_response_cutoff(&self, metadata: &MetadataMap) -> Result<DeliveryCutoff, Status> {
        let until = metadata.get(GATEWAY_ANSWER_DEADLINE_HEADER)
            .and_then(|value| value.to_str().ok()?.parse().ok())
            .ok_or_else(relay_read_deadline)?;
        self.member_cutoff(until)
    }

    async fn local_family_subject_page(
        &self,
        database: &HostedDatabase,
        source: MemberRead,
        authority: &OwnerGrant<'_>,
        selection: &Selection,
        work: MemberSubjectWork,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> Result<MemberPage, Status> {
        let history = authority.routing.family_subject_history(authority.member).map_err(member_error)?;
        let (page, delivery) = database
            .family_subject_page(
                source,
                &history,
                authority,
                &selection.routes,
                selection.subject,
                work,
                selection.limit,
                cancellation,
            )
            .await
            .map_err(member_error)?;
        let grant = delivery.grant(cancellation).await.map_err(member_error)?;
        if !grant.is_bounded() {
            return Err(relay_read_deadline());
        }
        Ok(MemberPage {
            reply: proto::FamilyMemberPageReply {
                ceiling: page.ceiling,
                next: page.next.map(wire_position),
                rows_scanned: page.rows_scanned,
                edep_evidence: edep::encode(page.custody_edep, edep::Opening::SingleLog)
                    .map_err(super::member_edep_status)?,
                hits: page.hits.into_iter().map(|hit| proto::FamilySubjectHit {
                    member_database_id: to_wire(hit.member_database_id),
                    unit: Bytes::from(hit.unit.bytes()),
                    label: Bytes::copy_from_slice(hit.label()),
                    place: Bytes::from(hit.place),
                }).collect(),
                member_database_id: to_wire(DatabaseId(database.database_id())),
            },
            delivery: Delivery::Local(grant),
        })
    }

    pub(super) async fn family_member_page(
        &self,
        request: Request<proto::FamilyMemberPageRequest>,
    ) -> Result<Response<proto::FamilyMemberPageReply>, Status> {
        let routing = self.family_member_routing().ok_or_else(incomplete)?;
        let egress =
            rtdb_grpc::router::require_egress::<Arc<ConnectionEgress>>(request.extensions())?.clone();
        let query = request.get_ref().query.as_ref().ok_or_else(protected)?;
        query.check_bytes(query.encoded_len())?;
        let (selection, _) = Selection::open(query)?;
        let body_bytes = request.get_ref().encoded_len();
        let resumed = query.resume_bytes();
        let charged_bytes = 32 * (body_bytes - resumed) + 4 * resumed;
        let page = if request.get_ref().routed.is_some() {
            self.require_features(request.metadata())?;
            let admitted = Admitted::of(&request)?;
            let (metadata, _, body) = request.into_parts();
            let _charged = charge(admitted.memory(), charged_bytes, 1)?;
            run(&admitted, self.read_family_member(
                routing, body, &selection, admitted.origin(), Some((&admitted, metadata)), admitted.cancellation(),
            ), RefusalEffect::NotApplied).await??
        } else {
            let peer = PublicCall::of(&request)?;
            let _charged = charge(peer.memory(), charged_bytes, 1)?;
            let origin = RequestOrigin { relayed: true, ..Default::default() };
            peer.cancellation().run_until_cancelled(self.read_family_member(
                routing, request.into_inner(), &selection, origin, None, peer.cancellation(),
            )).await.ok_or_else(incomplete)??
        };
        let cutoff = page.delivery.cutoff().ok_or_else(relay_read_deadline)?;
        let mut response = Response::new(page.reply);
        set_cutoff(response.metadata_mut(), &cutoff)?;
        page.delivery.handoff(&egress, Some(cutoff))?;
        Ok(response)
    }
}

fn set_cutoff(metadata: &mut MetadataMap, cutoff: &DeliveryCutoff) -> Result<(), Status> {
    let value = cutoff
        .wire_nanos()
        .ok_or_else(relay_read_deadline)?
        .to_string()
        .parse()
        .map_err(|_| relay_read_deadline())?;
    metadata.insert(GATEWAY_ANSWER_DEADLINE_HEADER, value);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn family_subject_read_refuses_a_unit_only_client() {
        let mut metadata = MetadataMap::new();
        assert!(require_hit_support(&metadata).is_err());
        metadata.append(super::super::REQUIRE_FEATURES, "typed.family-subject-scan".parse().unwrap());
        assert!(require_hit_support(&metadata).is_err());
        metadata.append(super::super::REQUIRE_FEATURES, "typed.describe, typed.family-subject-hits".parse().unwrap());
        assert!(require_hit_support(&metadata).is_ok());
    }

    #[test]
    fn family_relay_checks_the_delegated_member_and_exact_family_hit() {
        let selection = Selection {
            routes: Predicate {
                table: rtdb_typed::erase::binding::table(),
                places: Default::default(),
                families: [b"family".to_vec()].into(),
                valid: rtdb_typed::filter::ValidSelect::All,
                filter: None,
            },
            subject: [3; 32],
            limit: 1,
            work: proto::WorkBudget { member_visits: 1, rows_scanned: 1 },
        };
        let member = DatabaseId([4; 16]);
        let place = Bytes::from_static(b"family\0member");
        let hit = proto::FamilySubjectHit {
            member_database_id: to_wire(member),
            unit: Bytes::from(BoundUnit::new_dated(1, 0, [5; 10]).unwrap().bytes()),
            place: place.clone(),
            label: place,
        };
        let reply = proto::FamilyMemberPageReply {
            ceiling: 9,
            next: None,
            rows_scanned: 1,
            edep_evidence: None,
            hits: vec![hit],
            member_database_id: to_wire(member),
        };
        let check = |page: &proto::FamilyMemberPageReply| {
            selection.check_member_reply(page, member, Some(9), 1, None)
        };
        assert!(check(&reply).is_ok());
        assert!(check(&proto::FamilyMemberPageReply { hits: Vec::new(), ..reply.clone() }).is_ok());
        assert!(check(&proto::FamilyMemberPageReply { ceiling: 9, ..Default::default() }).is_err());
        assert!(check(&proto::FamilyMemberPageReply { ceiling: 10, ..reply.clone() }).is_err());
        assert!(check(&proto::FamilyMemberPageReply { rows_scanned: 2, ..reply.clone() }).is_err());
        let mut wrong_member = reply.clone();
        wrong_member.hits[0].member_database_id = to_wire(DatabaseId([8; 16]));
        assert!(check(&wrong_member).is_err());
        let mut wrong_label = reply.clone();
        wrong_label.hits[0].label = Bytes::from_static(b"family");
        assert!(check(&wrong_label).is_err());
        let mut undated = reply.clone();
        let mut bytes = undated.hits[0].unit.to_vec();
        bytes[8..16].copy_from_slice(b"RTDBIND1");
        undated.hits[0].unit = bytes.into();
        assert!(check(&undated).is_err());
        let mut outside_family = reply;
        outside_family.hits[0].place = Bytes::from_static(b"private\0member");
        outside_family.hits[0].label = outside_family.hits[0].place.clone();
        assert!(check(&outside_family).is_err());
    }

    #[test]
    fn cursor_keeps_every_intake_ceiling_and_exclusive_candidate() {
        let members = vec![(DatabaseId([1; 16]), 20), (DatabaseId([2; 16]), 5)];
        let mut cursor = Cursor {
            members: members.clone(),
            intaken: members.len(),
            current: 0,
            position: None,
        };
        cursor.advance(None);
        let after = proto::FamilyMemberPosition {
            table: 1, part: 0, suffix: Bytes::from_static(&[1]), place: Bytes::from_static(b"place"),
        };
        cursor.advance(Some(after.clone()));
        let sealed = Progress::Read(cursor).encode(&[3; 32]).unwrap();
        let root = DatabaseId([1; 16]);
        let Progress::Read(cursor) = Progress::decode(&sealed, &[3; 32], root).unwrap() else { unreachable!() };
        assert_eq!(cursor.current, 1);
        assert_eq!(cursor.members, members);
        assert_eq!(cursor.position, Some(after));
        assert!(Progress::decode(&sealed, &[4; 32], root).is_none());
    }
}
