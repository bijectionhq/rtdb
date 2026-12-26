//! The member-read exchange for ordered descendant adoption.

#[path = "descendant_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod descendant_step;

use std::collections::BTreeMap;

use rtdb_adapter_api::typed::append::{binding_ref_from_wire, binding_ref_to_wire};
use rtdb_database::serving::FamilyPointGrant;
use rtdb_trust::capability::LabelCoverage;
use rtdb_typed::erase::binding::{BindingRef, BoundUnit, DescendantBindingProbe, DescendantBindingReader};
use rtdb_value::{coord::Version, error::UnsupportedKind, labels::{DecisionVisibility, WriteLabels}};

use super::*;
use super::member_step::{
    probe_basis, probe_results, probe_shape, read_live_point, read_probe_point, release_probe, write_probe_point,
};
use proto::binding_probe_result::{Live, State};

struct MemberProbe {
    service: FamilySubjects,
    admitted: Admitted,
    grant_chain: Bytes,
    request_digest: [u8; 32],
    not_after: i64,
}

struct PointGrant<'a> {
    authority: &'a OwnerGrant<'a>,
    delegated: Option<(&'a FamilySubjects, &'a proto::MemberReadDelegation, [u8; 32])>,
    bindings: &'a [BindingRef],
}

fn write_visibility(capability: &AdmittedCapability) -> DecisionVisibility {
    let writes = match capability.label_coverage() {
        LabelCoverage::All => WriteLabels::All,
        LabelCoverage::Only(labels) => WriteLabels::Only(labels.write.clone()),
    };
    capability.reader_scope().for_decision().with_write_labels(writes)
}

#[async_trait::async_trait]
impl FamilyPointGrant for PointGrant<'_> {
    async fn check_write(&self, ordinal: usize, binding: &BindingRef) -> rtdb_value::error::Result<()> {
        if !descendant_step::point_allowed(
            descendant_step::requested(self.bindings, ordinal) == Some(binding),
            binding.intent.descendant().map(|id| u128::from_be_bytes(id.0)),
            u128::from_be_bytes(self.authority.member.0),
        ) {
            return Err(ProtectedRowUnreadable.into());
        }
        if let Some((service, delegation, digest)) = self.delegated {
            service.member_authority(delegation, digest, self.authority.member, Right::Write).await.map_err(anomaly)?;
        }
        self.authority.check().await?;
        if !write_visibility(self.authority.authority.capability()).admits_write_label(&binding.place) {
            return Err(ProtectedRowUnreadable.into());
        }
        Ok(())
    }
}

impl FamilySubjects {
    pub(in crate::data::service) fn descendant_reader(
        &self, admitted: &Admitted, metadata: &MetadataMap, deadline: Option<Tick>, request_digest: [u8; 32],
    ) -> Option<Arc<dyn DescendantBindingReader>> {
        self.routing()?;
        let capability = admitted.principal().capability()?;
        let grant = metadata.get(rtdb_auth::CAPABILITY_CHAIN_HEADER)?;
        Some(Arc::new(MemberProbe {
            service: self.clone(),
            admitted: admitted.clone(),
            grant_chain: Bytes::copy_from_slice(grant.as_encoded_bytes()),
            request_digest,
            not_after: descendant_step::probe_expiry(
                self.wall.now().saturating_add(time_left(self.monotonic.as_ref(), deadline)).as_micros(),
                capability.expires_at().as_micros(),
            ),
        }))
    }

    pub(in crate::data::service) async fn read_descendant_probe(
        &self, request: proto::DescendantBindingProbeRequest, origin: RequestOrigin,
        client: Option<(&Admitted, MetadataMap)>,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> Result<MemberPage<proto::DescendantBindingProbeReply>, Status> {
        let routing = self.routing().ok_or_else(incomplete)?;
        if !probe_shape(request.parent_request_digest.len(), request.bindings.len()) {
            return Err(protected());
        }
        let digest = member_read::descendant_probe_digest(&request);
        let (member, authority) = self.asked_member(
            &request.delegation, &request.routed, client.as_ref().map(|(admitted, _)| *admitted), digest, Right::Write, None,
        ).await?;
        let routed = origin.relayed;
        let (target, authority) = self.authorized_member(routing, member, authority, origin).await?;
        let bindings = request.bindings.iter().map(binding_ref_from_wire).collect::<Result<Vec<_>, _>>()?;
        let visibility = write_visibility(authority.authority.capability());
        if bindings.iter().any(|binding| {
            descendant_step::rejects_binding(
                binding.intent.descendant().map(|id| u128::from_be_bytes(id.0)),
                u128::from_be_bytes(member.0),
                !visibility.admits_write_label(&binding.place),
            )
        }) {
            return Err(protected());
        }
        if !reads_at(seat(&target), routed) { return Err(incomplete()); }
        let (database, attached, source, _hold) = match target {
            FamilyMemberTarget::Writer(WriterTarget::Peer(peer)) => {
                let session = peer.relay_member(self.ingress.pool()).map_err(member_error)?;
                let mut peer = relay_to_peer(peer).await.map_err(|_| incomplete())?;
                let metadata = client.map(|(_, metadata)| metadata).unwrap_or_default();
                let request = Request::from_parts(metadata, Default::default(), request);
                let anchor = bijection_effects::RelayAnchor::sample(&self.monotonic);
                let response = peer.descendant_binding_probe(request).await?;
                let delivery = self.member_delivery(&session, response.metadata(), &anchor)?;
                return Ok(MemberPage { reply: response.into_inner(), delivery });
            }
            FamilyMemberTarget::Writer(WriterTarget::Local { catalog, hold }) => {
                let attachment = self.catalog.serving(&catalog).map_err(|_| incomplete())?;
                if !step::member_served(&attachment.placed().database_id(), &member.0) { return Err(protected()); }
                attachment.placed().authorize_provisioned(authority.authority.tenant_member()).map_err(member_error)?;
                (None, Some(attachment), MemberRead::Writer, Some(hold))
            }
            FamilyMemberTarget::Dormant { database, hold } => (Some(database), None, MemberRead::Dormant, Some(hold)),
        };
        let database = attached.as_ref().map(|attachment| attachment.placed()).or(database.as_ref()).ok_or_else(incomplete)?;
        if !step::member_served(&database.database_id(), &member.0) { return Err(protected()); }
        let history = routing.family_subject_history(member).map_err(member_error)?;
        let delegated = request.delegation.as_ref().map(|delegation| {
            (self, delegation, member_read::descendant_probe_digest(&request))
        });
        let grant = PointGrant { authority: &authority, delegated, bindings: &bindings };
        let (results, delivery) = database.descendant_binding_probe(
            source, &history, &grant, &visibility, &bindings, cancellation,
        ).await.map_err(member_error)?;
        let release = authority.release(self.monotonic.now()).await.map_err(member_error)?;
        if let Some(attachment) = &attached {
            database.authorize_provisioned(authority.authority.tenant_member()).map_err(member_error)?;
            self.catalog.require_current(attachment).map_err(|_| incomplete())?;
        }
        let grant = delivery.grant(cancellation).await.map_err(member_error)?;
        if !grant.is_bounded() { return Err(relay_read_deadline()); }
        let round = database.keeper_round().await.map_err(member_error)?;
        Ok(MemberPage { reply: encode(results)?, delivery: Delivery::Local { grant, release, round } })
    }


}

#[async_trait::async_trait]
impl DescendantBindingReader for MemberProbe {
    async fn probe(&self, descendant: DatabaseId, bindings: &[BindingRef]) -> rtdb_value::error::Result<Vec<DescendantBindingProbe>> {
        let principal = self.admitted.principal();
        let capability = principal.capability().ok_or(ProtectedRowUnreadable)?;
        capability.check(self.service.wall.now())?;
        let signer = capability.pool_signer().ok_or_else(|| anomaly(incomplete()))?;
        let admission = delegating_actor(&self.admitted, capability)?;
        let mut request = proto::DescendantBindingProbeRequest {
            delegation: None,
            parent_request_digest: Bytes::copy_from_slice(&self.request_digest),
            bindings: bindings.iter().map(binding_ref_to_wire).collect(),
            routed: None,
        };
        let mut delegation = proto::MemberReadDelegation {
            admission: Some(admission),
            grant_chain: self.grant_chain.clone(),
            request_digest: Bytes::copy_from_slice(&member_read::descendant_probe_digest(&request)),
            member: Bytes::copy_from_slice(&descendant.0),
            not_after: self.not_after,
            signature: Bytes::new(),
        };
        member_read::seal(&mut delegation, capability.cell().as_str(), capability.pool().as_str(), &signer)?;
        request.delegation = Some(delegation);
        let cancellation = self.admitted.cancellation();
        let page = self.service.read_descendant_probe(request, RequestOrigin::default(), None, cancellation).await.map_err(anomaly)?;
        let live = page.delivery.cutoff().map(|cutoff| cutoff.is_live());
        let reply = release_probe(live, page.reply).ok_or_else(|| anomaly(relay_read_deadline()))?;
        decode(reply, bindings).map_err(anomaly)
    }
}

fn encode(results: Vec<DescendantBindingProbe>) -> Result<proto::DescendantBindingProbeReply, Status> {
    let mut basis = None;
    let bindings = results.into_iter().map(|result| {
        let state = match result {
            DescendantBindingProbe::Live { unit, issued, basis: observed } => {
                let agrees = basis.as_ref().map(|prior| prior == &observed);
                basis = Some(probe_basis(agrees, observed).ok_or_else(incomplete)?);
                let (unit, issued) = write_probe_point(unit, issued.0);
                State::Live(Live { unit: unit.bytes().into(), issued })
            }
            DescendantBindingProbe::Freezing => State::Freezing(proto::Empty {}),
            DescendantBindingProbe::NotLive => State::NotLive(proto::Empty {}),
        };
        Ok(proto::BindingProbeResult { state: Some(state) })
    }).collect::<Result<_, Status>>()?;
    let basis = basis.unwrap_or_default().into_iter().map(|(issuer, through)| {
        let (issuer, through) = write_probe_point(issuer, through.0);
        proto::BindingProbeMark { issuer: Bytes::copy_from_slice(&issuer.0), through }
    }).collect();
    Ok(proto::DescendantBindingProbeReply { bindings, basis })
}

fn decode(
    reply: proto::DescendantBindingProbeReply, bindings: &[BindingRef],
) -> Result<Vec<DescendantBindingProbe>, Status> {
    let results = probe_results(reply.bindings, bindings.len()).ok_or_else(incomplete)?;
    let mut basis = BTreeMap::new();
    for mark in reply.basis {
        let (issuer, through) = read_probe_point(DatabaseId::from_slice(&mark.issuer), mark.through).ok_or_else(incomplete)?;
        if !descendant_step::new_issuer(basis.insert(issuer, Version(through))) { return Err(incomplete()); }
    }
    results.into_iter().zip(bindings).map(|(result, binding)| {
        Ok(match result.state.ok_or_else(incomplete)? {
            State::Live(live) => {
                let unit = BoundUnit::from_bytes(&live.unit).map(|unit| (unit, unit.same(binding.intent.unit())));
                let (unit, issued) = read_live_point(unit, live.issued).ok_or_else(incomplete)?;
                DescendantBindingProbe::Live { unit, issued: Version(issued), basis: basis.clone() }
            }
            State::Freezing(_) => DescendantBindingProbe::Freezing,
            State::NotLive(_) => DescendantBindingProbe::NotLive,
        })
    }).collect()
}

fn anomaly(status: Status) -> Anomaly {
    use descendant_step::Failure;
    use tonic::Code;
    let refused = crate::protocol::status::decode_status_refusal(&status).and_then(|refusal| refusal.reason);
    let code = status.code();
    match descendant_step::failure(
        matches!(refused, Some(proto::refusal::Reason::ReplicationDiffers(_))),
        descendant_step::denied(code == Code::PermissionDenied, code == Code::Unauthenticated),
        code == Code::Unimplemented,
    ) {
        Failure::Replication => Anomaly::from_code(rtdb_log::errors::REPLICATION_DIFFERS, status.message()),
        Failure::Protected => ProtectedRowUnreadable.into(),
        Failure::Unsupported => {
            let kind = Kind::Unsupported(UnsupportedKind::Unsupported);
            Anomaly::from_code(kind.code(), status.message())
                .with_context("feature", "typed.unit-binding-adoption".into())
        }
        Failure::Incomplete => rtdb_database::errors::incomplete_family_member("The descendant binding probe could not hold a current member cut"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::erase::binding::BindingIntent;

    #[test]
    fn a_binding_grant_cannot_move_to_another_ordinal_member_or_label() {
        use descendant_step::{requested, rejects_binding};
        let bindings = [17, 19];
        assert_eq!(requested(&bindings, 1), Some(&19));
        assert_eq!(requested(&bindings, 2), None);
        assert_eq!(requested(&bindings, usize::MAX), None);
        assert!(rejects_binding(None, 0, false));
        assert!(rejects_binding(Some(3), 4, false));
        assert!(rejects_binding(Some(3), 3, true));
        assert!(!rejects_binding(Some(0), 0, false));
    }

    #[test]
    fn descendant_points_need_the_ordinal_member_and_both_lifetime_bounds() {
        use descendant_step::{Failure, failure, point_allowed, probe_expiry};
        assert!(point_allowed(true, Some(11), 11));
        assert!(!point_allowed(false, Some(11), 11));
        assert!(!point_allowed(true, Some(11), 12));
        assert!(!point_allowed(true, None, 0));
        assert_eq!(probe_expiry(i64::MAX, -1), -1);
        assert_eq!(probe_expiry(i64::MIN, 0), i64::MIN);
        assert!(matches!(failure(true, true, false), Failure::Replication));
        for error in [Status::permission_denied("protected"), Status::unauthenticated("missing")] {
            let protected: Anomaly = ProtectedRowUnreadable.into();
            assert_eq!(anomaly(error).code, protected.code);
        }
    }

    #[test]
    fn descendant_probe_missing_receiver_and_transport_failure_are_typed_refusals() {
        let missing = anomaly(Status::unimplemented("No descendant probe receiver"));
        assert!(missing.is(&Kind::Unsupported(UnsupportedKind::Unsupported)));
        for error in [Status::unavailable("connection lost"), Status::unknown("connection reset")] {
            assert_eq!(anomaly(error).code, rtdb_writer::errors::INCOMPLETE);
        }
    }

    #[test]
    fn a_probe_refused_for_another_replication_policy_is_not_told_as_incomplete() {
        let refused = super::super::member_error(Anomaly::from_code(rtdb_log::errors::REPLICATION_DIFFERS, "Another policy"));
        assert_eq!(anomaly(refused).code, rtdb_log::errors::REPLICATION_DIFFERS);
        assert_eq!(anomaly(incomplete()).code, rtdb_writer::errors::INCOMPLETE);
    }

    #[test]
    fn only_a_live_delivery_can_release_its_exact_dated_unit() {
        let unit = BoundUnit::new_dated(1, 0, [5; 10]).unwrap();
        let next = BoundUnit::new_dated(1, 1, [5; 10]).unwrap();
        let binding = BindingRef {
            place: vec![1], subject: [2; 32], intent: BindingIntent::Adopt { unit, descendant: DatabaseId([4; 16]) },
        };
        let probe = |unit| DescendantBindingProbe::Live { unit, issued: Version(u64::MAX), basis: BTreeMap::new() };
        let reply = encode(vec![probe(unit)]).unwrap();
        assert!(release_probe(None, reply.clone()).is_none());
        assert!(release_probe(Some(false), reply.clone()).is_none());
        let asked = std::slice::from_ref(&binding);
        assert_eq!(decode(release_probe(Some(true), reply).unwrap(), asked).unwrap(), vec![probe(unit)]);
        assert!(decode(encode(vec![probe(next)]).unwrap(), asked).is_err());
    }

    #[test]
    fn a_probe_keeps_zero_versions_and_refuses_missing_marks_or_disagreeing_bases() {
        let issuer = DatabaseId([3; 16]);
        let descendant = DatabaseId([4; 16]);
        let unit = BoundUnit::new_dated(1, 0, [5; 10]).unwrap();
        let binding = BindingRef { place: vec![1], subject: [2; 32], intent: BindingIntent::Adopt { unit, descendant } };
        let live = |through| DescendantBindingProbe::Live { unit, issued: Version(0), basis: [(issuer, Version(through))].into() };
        assert!(encode(vec![live(0), live(1)]).is_err());
        let mut reply = encode(vec![live(0)]).unwrap();
        let asked = std::slice::from_ref(&binding);
        assert_eq!(decode(reply.clone(), asked).unwrap(), vec![live(0)]);
        assert!(decode(reply.clone(), &[]).is_err());
        let mut unmarked = reply.clone();
        unmarked.basis[0].through = None;
        assert!(decode(unmarked, asked).is_err());
        let Some(State::Live(point)) = reply.bindings[0].state.as_mut() else { unreachable!() };
        point.issued = None;
        assert!(decode(reply, asked).is_err());
    }

    #[test]
    fn descendant_probe_replies_bind_the_exact_units_and_have_unique_issuer_marks() {
        let issuer = DatabaseId([1; 16]);
        let member = DatabaseId([2; 16]);
        let unit = BoundUnit::new_dated(10, 0, [2; 10]).unwrap();
        let binding = BindingRef { place: vec![1], subject: [2; 32], intent: BindingIntent::Adopt { unit, descendant: member } };
        let live = DescendantBindingProbe::Live { unit, issued: Version(10), basis: [(issuer, Version(8))].into() };
        let mut reply = encode(vec![live.clone()]).unwrap();
        assert_eq!(decode(reply.clone(), std::slice::from_ref(&binding)).unwrap(), vec![live]);
        let mut undated = reply.clone();
        let Some(State::Live(live)) = undated.bindings[0].state.as_mut() else { unreachable!() };
        let mut bytes = live.unit.to_vec();
        bytes[8..16].copy_from_slice(b"RTDBIND1");
        live.unit = bytes.into();
        assert_eq!(decode(undated, std::slice::from_ref(&binding)).unwrap_err().code(), incomplete().code());
        reply.basis.push(reply.basis[0].clone());
        assert!(decode(reply, &[binding]).is_err());
    }
}
