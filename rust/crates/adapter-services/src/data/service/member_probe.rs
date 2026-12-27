//! What a writer asks of another member of its fork family, and how that member answers it.

use rtdb_domain::tenant::{TenantMember, TenantSelector};
use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_adapter_api::evidence::member_read;
use rtdb_database::{delivery::adapter::AdapterReadGrant, serving::{MemberRead, ServingCatalog}};
use rtdb_grpc::{admission::Admitted, origin::RequestOrigin};
use rtdb_trust::trust_roots::AdmittedCapability;
use {rtdb_value::{coord::DatabaseId, error::{Anomaly, Kind, NotFoundKind, UnavailableKind}}, rtdb_domain::scope::ProtectedRowUnreadable};

use rtdb_auth::{AnswerRelease, Right, chain::ChainAdmission};
use rtdb_domain::relay::relay_witness::RelayWitness;
use rtdb_delivery::egress::StreamEgress;
use rtdb_database::delivery::{DeliveryCutoff, egress::AdmitAnswer};
use logkeeper_effects::{Monotonic, RelayAnchor, Tick, WallClock};
use tonic::{Status, metadata::MetadataMap};

use crate::protocol::{proto::{self, refusal::Reason}, status::{settled_refusal, status_from_refusal}};
use crate::data::adapter::{AdapterIngress, FamilyMemberRouting, FamilyMemberTarget, WriterTarget};
use super::{RelayAnswer, family_peer, handoff, relay_read_deadline, relay_witness};

mod descendant;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod member_probe_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod member_step;
use member_probe_step::{self as step, Failure, Told};
use member_step::{DelegateActor, Seat, admits_delegate, reads_at};

const MAX_TIME: Duration = Duration::from_secs(30);
const MAX_TIME_NANOS: u64 = MAX_TIME.as_nanos() as u64;
const DEFAULT_SKEW_CEIL: Duration = Duration::from_secs(5);

fn seat(target: &FamilyMemberTarget) -> Seat {
    match target {
        FamilyMemberTarget::Writer(WriterTarget::Local { .. }) => Seat::Here,
        FamilyMemberTarget::Writer(WriterTarget::Peer(_)) => Seat::AtPeer,
        FamilyMemberTarget::Dormant { .. } => Seat::Dormant,
    }
}

/// What the delegation of a pool of this cell proves of the caller that it reads for.
struct MemberAuthority {
    capability: AdmittedCapability,
    delegation: member_read::VerifiedDelegation,
}

impl MemberAuthority {
    fn tenant_member(&self) -> Option<TenantMember<'_>> {
        self.delegation.account().map_or_else(
            || self.capability.tenant_member_key().map(|key_digest| TenantMember::CapabilityKey { cell: self.capability.cell(), key_digest }),
            |account| Some(account.member()),
        )
    }
}

/// The opaque key of the account that this node authenticated, for a delegation. None is the holder of the chain itself: the
/// receiver knows that key from the chain.
fn delegating_account(
    admitted: &Admitted, capability: &AdmittedCapability,
) -> rtdb_value::error::Result<Option<rtdb_wire::admission::v1::CapabilityKey>> {
    if admitted.origin().proof.key() != Some(capability.subject_key()) {
        return Err(ProtectedRowUnreadable.into());
    }
    let actor = admitted.principal().stable_actor(capability.cell()).ok_or(ProtectedRowUnreadable)?;
    match actor {
        TenantSelector::CapabilityKey { key_digest, .. } if capability.tenant_member_key() == Some(key_digest) => Ok(None),
        TenantSelector::CapabilityKey { .. } => Err(ProtectedRowUnreadable.into()),
        TenantSelector::Local { .. } | TenantSelector::Oidc { .. } =>
            Ok(Some((&actor.actor_key(capability.cell()).ok_or(ProtectedRowUnreadable)?).into())),
    }
}

struct OwnerGrant<'a> {
    authority: MemberAuthority,
    routing: &'a dyn FamilyMemberRouting,
    wall: &'a dyn logkeeper_effects::WallClock,
    member: DatabaseId,
    skew_ceil_micros: i64,
}

impl OwnerGrant<'_> {
    /// The release of one member answer under this grant, once it still holds, bounded by its capability's own window.
    async fn release(&self, sampled: Tick) -> rtdb_value::error::Result<AnswerRelease> {
        self.check().await?;
        let now = self.wall.now();
        self.authority.capability.authorize_member_page(self.member.0, now)?.into_answer_release(sampled, now)
    }

    async fn check(&self) -> rtdb_value::error::Result<()> {
        let capability = &self.authority.capability;
        self.routing.admit_family_member(self.member, self.authority.tenant_member(), capability.coverage()).await?;
        if self.routing.family_member_pool(self.member).await? != *capability.pool() {
            return Err(Anomaly::from_code(rtdb_trust::principal::errors::CAPABILITY_TARGET, "The member's logical pool changed"));
        }
        let now = self.wall.now();
        self.authority.delegation.require_live(now.as_micros(), self.skew_ceil_micros)?;
        capability.check(now)
    }
}

pub(super) enum Delivery {
    /// An answer read here, under its custody grant and the release its member authority minted for it, with the keeper
    /// round `(floor, ceiling)` taken once the read was done, which a routed answer caps its window from.
    Local { grant: AdapterReadGrant, release: AnswerRelease, round: (i64, i64) },
    /// An answer relayed from its serving peer: the cutoff and release this hop judged from the origin's `witness`, which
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

    /// The keeper witness that the answer carries (Lean `Logkeeper.WitnessedTime.Relay`): its own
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

pub(super) struct ProbeAnswer {
    pub(super) reply: proto::DescendantBindingProbeReply,
    pub(super) delivery: Delivery,
}

fn failure(kind: &Kind) -> Failure {
    match kind {
        Kind::NotFound(NotFoundKind::CutRetired) => Failure::CutRetired,
        Kind::NotFound(_) => Failure::NotFound,
        Kind::Forbidden(_) => Failure::Forbidden,
        // No later try on this node reads the member.
        Kind::Unavailable(UnavailableKind::ReplicationDiffers) => Failure::ReplicationDiffers,
        Kind::Unavailable(_) => Failure::Unavailable,
        Kind::Route(_) => Failure::Route,
        _ => Failure::Other,
    }
}

fn member_error(error: Anomaly) -> Status {
    use crate::protocol::status::reason_for_anomaly;
    let reason = match step::told(failure(&error.kind)) {
        Told::BasisRetired => Reason::BasisRetired(proto::refusal::BasisRetired {
            cause: proto::refusal::RetiredCause::Floor.into(),
            floor: error.retired_floor(),
            guard_index: None,
        }),
        Told::Protected => Reason::ProtectedRowUnreadable(proto::Empty {}),
        Told::Busy => Reason::Busy(proto::refusal::Busy {
            code: rtdb_database::errors::incomplete_family_member("A family member is incomplete").code.name.to_owned(),
            ..Default::default()
        }),
        Told::Own => reason_for_anomaly(&error),
    };
    status_from_refusal(
        settled_refusal(reason),
        "The member read was refused",
    )
}

fn protected() -> Status {
    member_error(ProtectedRowUnreadable.into())
}

pub(super) fn incomplete() -> Status {
    member_error(rtdb_database::errors::incomplete_family_member("A family member is incomplete"))
}

/// The time left for the member reads of a call: at most [`MAX_TIME`], and none past the deadline of the call.
fn time_left(monotonic: &dyn Monotonic, deadline: Option<Tick>) -> Duration {
    let left = deadline.map(|cutoff| cutoff.checked_duration_since(monotonic.now()).map_or(0, |left| left.as_nanos()));
    Duration::from_nanos(step::read_nanos(left, MAX_TIME_NANOS))
}

/// Asks a member of a fork family, and answers for one, on the calling task.
#[derive(Clone)]
pub(super) struct MemberProbes {
    pub(super) ingress: Arc<dyn AdapterIngress>,
    pub(super) chains: ChainAdmission,
    pub(super) catalog: Arc<dyn ServingCatalog>,
    pub(super) monotonic: Arc<dyn Monotonic>,
    pub(super) wall: Arc<dyn WallClock>,
}

impl MemberProbes {
    pub(super) fn routing(&self) -> Option<&dyn FamilyMemberRouting> {
        self.ingress.family_member_routing()
    }

    async fn member_authority(
        &self,
        delegation: &proto::MemberReadDelegation,
        request_digest: [u8; 32],
        member: DatabaseId,
        needed: Right,
    ) -> Result<MemberAuthority, Status> {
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
        let actor = match (delegation.account(), capability.tenant_member_key()) {
            (Some(_), _) => DelegateActor::Account,
            (None, Some(_)) => DelegateActor::OfChain,
            (None, None) => DelegateActor::Nobody,
        };
        if !admits_delegate(capability.pool().as_str() == pool, capability.rights().contains(needed), actor) {
            return Err(protected());
        }
        Ok(MemberAuthority { capability, delegation })
    }

    async fn authorized_member<'a>(
        &'a self,
        routing: &'a dyn FamilyMemberRouting,
        member: DatabaseId,
        authority: MemberAuthority,
        origin: RequestOrigin,
    ) -> Result<(FamilyMemberTarget, OwnerGrant<'a>), Status> {
        routing.admit_family_member(member, authority.tenant_member(), authority.capability.coverage()).await.map_err(member_error)?;
        let skew_ceil = routing.member_read_skew(member).await.map_err(member_error)?.unwrap_or(DEFAULT_SKEW_CEIL);
        let skew_ceil_micros = step::skew_micros(skew_ceil.as_micros()).ok_or_else(incomplete)?;
        let authority = OwnerGrant { authority, routing, wall: self.wall.as_ref(), member, skew_ceil_micros };
        authority.check().await.map_err(member_error)?;
        let target = routing.family_member_target(member, origin).await.map_err(member_error)?;
        Ok((target, authority))
    }

    /// A member answer relayed from its serving peer, judged by the origin's witness it carries from this hop's
    /// `anchor`, sampled before the request was sent.
    fn member_delivery(
        &self, session: &rtdb_identity::network_caps::RelaySession, metadata: &MetadataMap, anchor: &RelayAnchor,
    ) -> Result<Delivery, Status> {
        let witness = relay_witness(metadata).ok_or_else(relay_read_deadline)?;
        let RelayAnswer { cutoff, release, witness } = RelayAnswer::new(session, witness, anchor, &self.monotonic)
            .ok_or_else(relay_read_deadline)?;
        Ok(Delivery::Remote { cutoff, release, witness })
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
    fn a_member_of_another_replication_policy_is_not_told_as_busy() {
        let told = |code| {
            let status = member_error(Anomaly::from_code(code, "The member was not read"));
            crate::protocol::status::decode_status_refusal(&status).unwrap().reason.unwrap()
        };
        assert!(matches!(told(rtdb_frame_evidence::errors::REPLICATION_DIFFERS), Reason::ReplicationDiffers(_)));
        assert!(matches!(told(rtdb_database::errors::incomplete_family_member("x").code), Reason::Busy(_)));
    }
}
