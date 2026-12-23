//! An issuance-bounded family scan and the receiving member exchanges.

use rtdb_domain::tenant::{TenantMember, TenantSelector};
use rtdb_adapter_api::evidence::edep;
use std::{num::NonZeroU32, sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_adapter_api::{evidence::member_read, typed};
use rtdb_cell::pool_reads::FamilyRoster;
use rtdb_database::{
    feeds::AdapterReadGrant,
    serving::{FamilySubjectGrant, MemberRead, MemberSubjectPosition, MemberSubjectWork, HostedDatabase},
};
use rtdb_grpc::{admission::Admitted, origin::{RequestOrigin, GATEWAY_RELAY_WITNESS_HEADER}};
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
};
use rtdb_domain::{
    names::PoolName,
};
use sha2::{Digest, Sha256};

use rtdb_auth::{AnswerRelease, Right, chain::ChainAdmission};
use rtdb_database::delivery::{DeliveryCutoff, RelayWitness, egress::{StreamEgress, routed_answer_cutoff}};
use rtdb_database::serving::ServingCatalog;
use logkeeper_contract::effects::{Monotonic, RelayAnchor, Tick, WallClock};
use rtdb_typed::read::ReadReport;
use rtdb_value::{coord::DatabaseId, error::Anomaly};
use rtdb_adapter_api::pool_relay::FAMILY_RELAY_FEATURE;
use tonic::{Request, Status, metadata::MetadataMap};

use crate::protocol::{
    RefusalEffect, database::to_wire, proto::{self, refusal::Reason},
    status::{observe_wire_edep, status_from_refusal, unsupported_status, unavailable_status},
};
use rtdb_adapter_api::status::invalid_request_status;
use crate::data::adapter::{AdapterIngress, FamilyMemberRouting, FamilyMemberTarget, WriterTarget};
use super::{RelayAnswer, from_wire_witness, relay_witness, REQUIRE_HEADER, authorize, handoff, pre, read_index_refusal, relay_read_deadline, relay_to_peer};

mod cursor;
mod descendant;
use cursor::{Cursor, MAX_MEMBERS, Progress};
use super::FamilyRelay;
use crate::data::{adapter::right_of, writer_step::read_needs};

pub(super) const FEATURE: &str = "typed.family-subject-hits";
pub(super) const MAX_TIME: Duration = Duration::from_secs(30);
const DEFAULT_SKEW_CEIL: Duration = Duration::from_secs(5);

fn invalid_cursor() -> Status {
    invalid_request_status("Invalid family subject cursor")
}

pub(super) fn require_hit_support(metadata: &MetadataMap) -> Result<(), Status> {
    let supports_hits = metadata.get_all(REQUIRE_HEADER).iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|names| names.split(',').map(str::trim))
        .any(|feature| feature == FEATURE);
    if !supports_hits {
        return Err(unsupported_status(FEATURE, "Family reads require a client that accepts binding hits"));
    }
    Ok(())
}

pub(super) struct Selection {
    routes: Predicate,
    subject: [u8; 32],
    limit: u32,
    work: proto::WorkBudget,
}

impl Selection {
    pub(super) fn open(request: &proto::ReadRequest) -> Result<(Self, &[u8]), Status> {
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
            || request.signed_cut.is_some()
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
            Self::Delegated { capability, delegation } => delegation.actor().member_in(capability.cell()),
        }
    }
}

fn delegating_actor(admitted: &Admitted, capability: &AdmittedCapability) -> rtdb_value::error::Result<rtdb_wire::admission::v1::Actor> {
    if admitted.origin().proof.key() != Some(capability.subject_key()) {
        return Err(ProtectedRowUnreadable.into());
    }
    let member = admitted.principal().tenant_member().ok_or(ProtectedRowUnreadable)?;
    rtdb_wire::admission::proved_actor(capability.cell(), member)
}

struct OwnerGrant<'a> {
    authority: MemberAuthority<'a>,
    routing: &'a dyn FamilyMemberRouting,
    wall: &'a dyn logkeeper_contract::effects::WallClock,
    member: DatabaseId,
    skew_ceil_micros: i64,
}

impl OwnerGrant<'_> {
    /// The release of one member page under this grant, once it still holds, bounded by its capability's own window.
    async fn release(&self, sampled: logkeeper_contract::effects::Tick) -> rtdb_value::error::Result<AnswerRelease> {
        FamilySubjectGrant::check(self).await?;
        let now = self.wall.now();
        self.authority.capability().authorize_member_page(self.member.0, now)?.into_answer_release(sampled, now)
    }
}

#[async_trait::async_trait]
impl FamilySubjectGrant for OwnerGrant<'_> {
    fn reader_scope(&self) -> ReaderScope {
        self.authority.capability().reader_scope()
    }

    async fn check(&self) -> rtdb_value::error::Result<()> {
        let capability = self.authority.capability();
        let account = self.authority.tenant_member();
        if let MemberAuthority::Client { root, root_name, home, .. } = &self.authority {
            self.routing.admit_routed_family(*root, root_name.as_deref(), self.member, home, account, capability.coverage()).await?;
        }
        self.routing.admit_family_member(self.member, account, capability.coverage()).await?;
        if self.routing.family_member_pool(self.member).await? != *capability.pool() {
            return Err(Anomaly::from_code(rtdb_auth::errors::CAPABILITY_TARGET, "The member's logical pool changed"));
        }
        let now = self.wall.now();
        if let MemberAuthority::Delegated { delegation, .. } = &self.authority {
            delegation.require_live(now.as_micros(), self.skew_ceil_micros)?;
        }
        capability.check(now)
    }
}

pub(super) enum Delivery {
    /// A page read here, under its custody grant and the release its member authority minted for it, with the keeper
    /// round `(floor, ceiling)` taken once the read was done, which a routed answer caps its window from.
    Local { grant: AdapterReadGrant, release: AnswerRelease, round: (i64, i64) },
    /// A page relayed from its serving peer: the cutoff and release this hop judged from the origin's `witness`, which
    /// a routed answer forwards unchanged.
    Remote { cutoff: DeliveryCutoff, release: AnswerRelease, witness: RelayWitness },
}

impl Delivery {
    pub(super) fn cutoff(&self) -> Option<DeliveryCutoff> {
        match self {
            Self::Local { grant, release, .. } => grant.transport().transport_deadline()?.bounded_by(release),
            Self::Remote { cutoff, .. } => Some(cutoff.clone()),
        }
    }

    /// The keeper witness a routed answer of this page carries (Lean `Logkeeper.WitnessedTime.Relay`): the page's own
    /// round with `cutoff`'s window capped from its floor when it was read here, the origin's witness unchanged when it
    /// was relayed.
    pub(super) fn relay_witness(&self, cutoff: &DeliveryCutoff) -> Result<RelayWitness, Status> {
        match self {
            Self::Local { round: (floor, ceiling), .. } => cutoff.relay_witness(*floor, *ceiling).ok_or_else(relay_read_deadline),
            Self::Remote { witness, .. } => Ok(*witness),
        }
    }

    pub(super) fn handoff(
        self,
        egress: &StreamEgress,
        cutoff: Option<DeliveryCutoff>,
    ) -> Result<(), Status> {
        match self {
            Self::Local { grant, release, .. } => handoff(egress, grant.into_transport(), release, cutoff),
            Self::Remote { cutoff: relay, release, .. } => {
                let cutoff = cutoff.map_or_else(|| relay.clone(), |cutoff| cutoff.earlier(&relay));
                egress.admit_relay(release, cutoff).map(|_| ()).map_err(|_| relay_read_deadline())
            }
        }
    }
}

pub(super) struct MemberPage<R = proto::FamilyMemberPageReply> {
    pub(super) reply: R,
    pub(super) delivery: Delivery,
}

fn member_error(error: Anomaly) -> Status {
    use crate::protocol::status::reason_for_anomaly;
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

pub(super) fn protected() -> Status {
    member_error(ProtectedRowUnreadable.into())
}

pub(super) fn incomplete() -> Status {
    member_error(rtdb_database::errors::incomplete_family_member("A family member is incomplete"))
}

/// The time left for the member reads of a call: at most [`MAX_TIME`], and none past the deadline of the call.
pub(super) fn time_left(monotonic: &dyn Monotonic, deadline: Option<Tick>) -> Duration {
    deadline.map_or(MAX_TIME, |cutoff| cutoff.checked_duration_since(monotonic.now()).unwrap_or(Duration::ZERO).min(MAX_TIME))
}

/// Coordinates family discovery and member reads on the calling task.
#[derive(Clone)]
pub(super) struct FamilySubjects {
    pub(super) ingress: Arc<dyn AdapterIngress>,
    pub(super) chains: ChainAdmission,
    pub(super) catalog: Arc<dyn ServingCatalog>,
    pub(super) monotonic: Arc<dyn Monotonic>,
    pub(super) wall: Arc<dyn WallClock>,
}

pub(super) struct FamilyRead {
    pub(super) reply: proto::ReadReply,
    pub(super) delivery: Option<Delivery>,
    pub(super) cutoff: Option<DeliveryCutoff>,
}

impl FamilySubjects {
    pub(super) fn routing(&self) -> Option<&dyn FamilyMemberRouting> {
        self.ingress.family_member_routing()
    }

    pub(super) async fn read(
        family: Option<&Self>,
        admitted: &Admitted,
        metadata: MetadataMap,
        body: proto::ReadRequest,
        report: &ReadReport,
        relay: Option<FamilyRelay>,
        deadline: Option<Tick>,
    ) -> Result<FamilyRead, Status> {
        require_hit_support(&metadata)?;
        let family = family.ok_or_else(|| unsupported_status(FEATURE, "Family reads require a pool member"))?;
        family.read_page(admitted, metadata, body, report, relay, deadline).await
    }

    async fn read_page(
        &self,
        admitted: &Admitted,
        metadata: MetadataMap,
        body: proto::ReadRequest,
        report: &ReadReport,
        mut relay: Option<FamilyRelay>,
        deadline: Option<Tick>,
    ) -> Result<FamilyRead, Status> {
        let routing = self
            .routing()
            .ok_or_else(|| unsupported_status(FEATURE, "Family reads require a pool member"))?;
        let (selection, after) = Selection::open(&body)?;
        let capability = admitted.principal().capability().ok_or_else(protected)?;
        authorize(admitted, &body.database, right_of(read_needs(false).grant), Some(self.ingress.pool()))?;
        let grant = metadata
            .get(rtdb_auth::CAPABILITY_CHAIN_HEADER)
            .ok_or_else(protected)?
            .as_encoded_bytes();
        let admission = delegating_actor(&admitted, capability).map_err(member_error)?;
        let not_after = self.wall
            .now()
            .saturating_add(time_left(self.monotonic.as_ref(), deadline))
            .min(capability.expires_at())
            .as_micros();
        let request_digest = member_read::request_digest(&body);
        let (root, tokens) = routing
            .family_root(&body.database, admitted.principal().tenant_member(), capability)
            .await
            .map_err(member_error)?;
        if let Some(id) = &body.database_id {
            crate::protocol::database::admit(root, id).map_err(read_index_refusal)?;
        }
        routing
            .admit_family_member(root, admitted.principal().tenant_member(), capability.coverage())
            .await
            .map_err(member_error)?;

        let mut context_input = body.clone();
        let shape = context_input.queries.first_mut().and_then(|query| query.shape.as_mut());
        let Some(proto::query::Shape::FamilySubjects(shape)) = shape else {
            return Err(rtdb_adapter_api::status::invalid_request_status("A family read names no family query"));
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
            if !capability.leaf().pool_ceiling.admits(&pool) {
                return Err(protected());
            }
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
                let anchor = RelayAnchor::sample(&self.monotonic);
                let result = relay.read(pool, request).await?;
                let reply = result.page.ok_or_else(incomplete)?;
                selection.check_member_reply(&reply, member, ceiling, rows_scanned, position.as_ref())?;
                // Ingress spends the target member's release on the client stream. The root
                // releases its own scan step under the root permit, shortened by that hop.
                let sampled = self.monotonic.now();
                let now = self.wall.now();
                let release = capability.authorize_member_page(root.0, now)
                    .and_then(|permit| permit.into_answer_release(sampled, now)).map_err(member_error)?;
                let witness = from_wire_witness(result.relay_witness.as_ref().ok_or_else(relay_read_deadline)?);
                let cutoff = DeliveryCutoff::relayed(&witness, &anchor, Arc::clone(&self.monotonic))
                    .and_then(|cutoff| cutoff.bounded_by(&release)).ok_or_else(relay_read_deadline)?;
                return Ok(MemberPage { reply, delivery: Delivery::Remote { cutoff, release, witness } });
            }
            let signer = capability.pool_signer().ok_or_else(incomplete)?;
            let mut delegation = proto::MemberReadDelegation {
                admission: Some(admission.clone()),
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
            self.read_family_member(request, &selection, admitted.origin(), None, admitted.cancellation())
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
                    observe_wire_edep(report, page.reply.admitted_edep())?;
                    cursor.intaken += 1;
                }
                while visits > 0 && rows > 0 && let Some(&(member, ceiling)) = cursor.members.get(cursor.current) {
                    visits -= 1;
                    let position = cursor.position.take();
                    let page = run_member(member, Some(ceiling), rows, position.clone()).await?;
                    selection.check_member_reply(&page.reply, member, Some(ceiling), rows, position.as_ref())?;
                    observe_wire_edep(report, page.reply.admitted_edep())?;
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
        capability.check(self.wall.now()).map_err(member_error)?;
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
            Arc::clone(&self.monotonic),
            Arc::clone(&self.wall),
        );
        let reply = proto::ReadReply {
            database_id: to_wire(root),
            outcome: Some(proto::read_reply::Outcome::Page(proto::ReadPage {
                complete: next.is_empty(),
                edep_evidence: {
                    let observed = report.evidence();
                    // The page spans databases and names no cut. Each member's reply was admitted at its own ceiling.
                    edep::encode(observed.cover, edep::Opening::from_placed(observed.placed), 0)
                        .map_err(pre)?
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
        Ok(FamilyRead { reply, delivery, cutoff })
    }

    async fn member_authority<'a>(
        &self,
        delegation: &'a proto::MemberReadDelegation,
        request_digest: [u8; 32],
        member: DatabaseId,
        needed: Right,
    ) -> Result<MemberAuthority<'a>, Status> {
        let chains = &self.chains;
        let (chain, roots) = chains
            .member_grant_roots(&delegation.grant_chain)
            .await
            .map_err(member_error)?;
        let pool = self.ingress.pool();
        let now = self.wall.now();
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
        // The current pool signature covers the full grant chain and the actor whose connection proved this leaf.
        let key = chain.unverified_leaf().map_err(member_error)?.subject_key;
        let capability = roots.admit(&chain, key, now).map_err(member_error)?;
        if capability.pool().as_str() != pool || !capability.rights().contains(needed) {
            return Err(protected());
        }
        if let TenantSelector::CapabilityKey { key_digest, .. } = delegation.actor()
            && capability.tenant_member_key() != Some(*key_digest)
        {
            return Err(protected());
        }
        Ok(MemberAuthority::Delegated { capability, delegation })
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
        let local = self.ingress.pool();
        if !matches!(capability.root(), rtdb_trust::capability::RootRef::Operator(_))
            || capability.pool().as_str() != local
            || !capability.leaf().pool_ceiling.admits(&home)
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

    pub(super) async fn read_family_member(
        &self,
        request: proto::FamilyMemberPageRequest,
        selection: &Selection,
        origin: RequestOrigin,
        client: Option<(&Admitted, MetadataMap)>,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> Result<MemberPage, Status> {
        let routing = self.routing().ok_or_else(incomplete)?;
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
                let session = peer.relay_member(self.ingress.pool()).map_err(member_error)?;
                let mut peer = relay_to_peer(peer).await.map_err(|_| incomplete())?;
                let ceiling = request.ceiling;
                let metadata = client.map(|(_, metadata)| metadata).unwrap_or_default();
                let request = Request::from_parts(metadata, Default::default(), request);
                let anchor = RelayAnchor::sample(&self.monotonic);
                let response = peer.family_member_page(request).await.map_err(|error| {
                    if error.code() == tonic::Code::Unavailable
                        || error.code() == tonic::Code::Unknown
                    {
                        incomplete()
                    } else {
                        error
                    }
                })?;
                let delivery = self.member_delivery(&session, response.metadata(), &anchor)?;
                let reply = response.into_inner();
                selection.check_member_reply(&reply, member, ceiling, rows_scanned, position.as_ref())?;
                Ok(MemberPage {
                    reply,
                    delivery,
                })
            }
            FamilyMemberTarget::Writer(WriterTarget::Local {
                catalog,
                hold: _hold,
            }) => {
                let attachment = self.catalog.serving(&catalog).map_err(|_| incomplete())?;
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
                self.catalog
                    .require_current(&attachment)
                    .map_err(|_| incomplete())?;
                authority.check().await.map_err(member_error)?;
                Ok(page)
            }
            FamilyMemberTarget::Dormant { database, hold: _view } if !routed => {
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
        let authority = OwnerGrant { authority, routing, wall: self.wall.as_ref(), member, skew_ceil_micros };
        authority.check().await.map_err(member_error)?;
        let target = routing.family_member_target(member, origin).await.map_err(member_error)?;
        Ok((target, authority))
    }

    /// A member page relayed from its serving peer, judged by the origin's witness it carries from this hop's
    /// `anchor`, sampled before the request was sent.
    fn member_delivery(
        &self, session: &rtdb_identity::network_caps::RelaySession, metadata: &MetadataMap, anchor: &RelayAnchor,
    ) -> Result<Delivery, Status> {
        let witness = relay_witness(metadata).ok_or_else(relay_read_deadline)?;
        let RelayAnswer { cutoff, release, witness } = RelayAnswer::new(session, witness, anchor, &self.monotonic)
            .ok_or_else(relay_read_deadline)?;
        Ok(Delivery::Remote { cutoff, release, witness })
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
        let release = authority.release(self.monotonic.now()).await.map_err(member_error)?;
        let round = database.keeper_round().await.map_err(member_error)?;
        Ok(MemberPage {
            reply: proto::FamilyMemberPageReply {
                ceiling: page.ceiling,
                next: page.next.map(wire_position),
                rows_scanned: page.rows_scanned,
                edep_evidence: edep::encode(page.custody_edep, edep::Opening::SingleLog, page.ceiling)
                    .map_err(pre)?,
                hits: page.hits.into_iter().map(|hit| proto::FamilySubjectHit {
                    member_database_id: to_wire(hit.member_database_id),
                    unit: Bytes::from(hit.unit.bytes()),
                    label: Bytes::copy_from_slice(hit.label()),
                    place: Bytes::from(hit.place),
                }).collect(),
                member_database_id: to_wire(DatabaseId(database.database_id())),
            },
            delivery: Delivery::Local { grant, release, round },
        })
    }


}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_member_read_gets_no_time_past_the_deadline_of_its_call() {
        let monotonic = rtdb_effects::system::monotonic();
        let left = |deadline| time_left(monotonic.as_ref(), deadline);
        let after = |seconds| Some(monotonic.now().saturating_add(Duration::from_secs(seconds)));
        assert_eq!(left(None), MAX_TIME);
        assert_eq!(left(Some(monotonic.now())), Duration::ZERO);
        assert!(left(after(5)) <= Duration::from_secs(5));
        assert_eq!(left(after(3600)), MAX_TIME);
    }

    #[test]
    fn family_subject_read_refuses_a_unit_only_client() {
        let mut metadata = MetadataMap::new();
        assert!(require_hit_support(&metadata).is_err());
        metadata.append(REQUIRE_HEADER, "typed.family-subject-scan".parse().unwrap());
        assert!(require_hit_support(&metadata).is_err());
        metadata.append(REQUIRE_HEADER, "typed.describe, typed.family-subject-hits".parse().unwrap());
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

}
