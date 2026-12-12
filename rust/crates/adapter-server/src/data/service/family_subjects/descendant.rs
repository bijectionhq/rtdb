//! The member-read exchange for ordered descendant adoption.

use std::collections::BTreeMap;

use rtdb_adapter_api::typed::append::{binding_ref_from_wire, binding_ref_to_wire};
use rtdb_database::serving::FamilyPointGrant;
use rtdb_trust::capability::LabelCoverage;
use rtdb_typed::erase::binding::{BindingRef, BoundUnit, DescendantBindingProbe};
use rtdb_value::{coord::Version, error::UnsupportedKind, labels::{DecisionVisibility, WriteLabels}};
use rtdb_writer::erasure::DescendantBindingReader;

use super::*;
use proto::binding_probe_result::{Live, State};

struct MemberProbe {
    service: DataService,
    admitted: Admitted,
    grant_chain: Bytes,
    request_digest: [u8; 32],
    not_after: i64,
}

struct PointGrant<'a> {
    authority: &'a OwnerGrant<'a>,
    delegated: Option<(&'a DataService, &'a proto::MemberReadDelegation, [u8; 32])>,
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
    fn mark_principal(&self) -> [u8; 32] {
        self.authority.authority.capability().subject_key()
    }

    async fn check_write(&self, ordinal: usize, binding: &BindingRef) -> rtdb_value::error::Result<()> {
        if self.bindings.get(ordinal) != Some(binding) || binding.intent.descendant() != Some(self.authority.member) {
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

impl DataService {
    pub(in crate::data::service) fn descendant_reader(
        &self, admitted: &Admitted, metadata: &MetadataMap, request_digest: [u8; 32],
    ) -> Option<Arc<dyn DescendantBindingReader>> {
        self.family_member_routing()?;
        admitted.principal().capability()?;
        let grant = metadata.get(rtdb_auth::CAPABILITY_CHAIN_HEADER)?;
        Some(Arc::new(MemberProbe {
            service: self.clone(),
            admitted: admitted.clone(),
            grant_chain: Bytes::copy_from_slice(grant.as_encoded_bytes()),
            request_digest,
            not_after: self.0.wall.now().saturating_add(timeout(metadata)).as_micros(),
        }))
    }

    async fn read_descendant_probe(
        &self, request: proto::DescendantBindingProbeRequest, origin: RequestOrigin,
        client: Option<(&Admitted, MetadataMap)>,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> Result<MemberPage<proto::DescendantBindingProbeReply>, Status> {
        let routing = self.family_member_routing().ok_or_else(incomplete)?;
        if request.parent_request_digest.len() != 32 || request.bindings.is_empty() {
            return Err(protected());
        }
        let (member, authority) = match (&request.delegation, &request.routed, client.as_ref()) {
            (Some(delegation), None, None) => {
                let member = DatabaseId::from_slice(&delegation.member).ok_or_else(protected)?;
                let authority = self.member_authority(
                    delegation, member_read::descendant_probe_digest(&request), member, Right::Write,
                ).await?;
                (member, authority)
            }
            (None, Some(routed), Some((admitted, _))) => self.client_member_authority(routed, admitted, Right::Write, None)?,
            _ => return Err(protected()),
        };
        let routed = origin.relayed;
        let (target, authority) = self.authorized_member(routing, member, authority, origin).await?;
        let bindings = request.bindings.iter().map(binding_ref_from_wire).collect::<Result<Vec<_>, _>>()?;
        let visibility = write_visibility(authority.authority.capability());
        if bindings.iter().any(|binding| {
            binding.intent.descendant() != Some(member) || !visibility.admits_write_label(&binding.place)
        }) {
            return Err(protected());
        }
        let (database, attached, source, _hold) = match target {
            FamilyMemberTarget::Writer(WriterTarget::Peer(peer)) if !routed => {
                let mut peer = relay(peer).await.map_err(|_| incomplete())?;
                let metadata = client.map(|(_, metadata)| metadata).unwrap_or_default();
                let request = Request::from_parts(metadata, Default::default(), request);
                let response = peer.descendant_binding_probe(request).await?;
                let cutoff = self.member_response_cutoff(response.metadata())?;
                return Ok(MemberPage { reply: response.into_inner(), delivery: Delivery::Relayed(cutoff) });
            }
            FamilyMemberTarget::Writer(WriterTarget::Local { catalog, hold }) => {
                let attachment = self.0.catalog.serving(&catalog).map_err(|_| incomplete())?;
                if attachment.placed().database_id() != member.0 { return Err(protected()); }
                attachment.placed().authorize_provisioned(authority.authority.account()).map_err(member_error)?;
                (None, Some(attachment), MemberRead::Writer, Some(hold))
            }
            FamilyMemberTarget::Dormant(database) if !routed => (Some(database), None, MemberRead::Dormant, None),
            _ => return Err(incomplete()),
        };
        let database = attached.as_ref().map(|attachment| attachment.placed()).or(database.as_ref()).ok_or_else(incomplete)?;
        if database.database_id() != member.0 { return Err(protected()); }
        let history = routing.family_subject_history(member).map_err(member_error)?;
        let delegated = request.delegation.as_ref().map(|delegation| {
            (self, delegation, member_read::descendant_probe_digest(&request))
        });
        let grant = PointGrant { authority: &authority, delegated, bindings: &bindings };
        let (results, delivery) = database.descendant_binding_probe(
            source, &history, &grant, &visibility, &bindings, cancellation,
        ).await.map_err(member_error)?;
        authority.check().await.map_err(member_error)?;
        if let Some(attachment) = &attached {
            database.authorize_provisioned(authority.authority.account()).map_err(member_error)?;
            self.0.catalog.require_current(attachment).map_err(|_| incomplete())?;
        }
        let grant = delivery.grant(cancellation).await.map_err(member_error)?;
        if !grant.is_bounded() { return Err(relay_read_deadline()); }
        Ok(MemberPage { reply: encode(results)?, delivery: Delivery::Local(grant) })
    }

    pub(in crate::data::service) async fn descendant_binding_probe(
        &self, request: Request<proto::DescendantBindingProbeRequest>,
    ) -> Result<Response<proto::DescendantBindingProbeReply>, Status> {
        let egress = rtdb_grpc::router::require_egress::<Arc<ConnectionEgress>>(request.extensions())?.clone();
        let body_bytes = request.get_ref().encoded_len();
        let page = if request.get_ref().routed.is_some() {
            self.require_features(request.metadata())?;
            let admitted = Admitted::of(&request)?;
            let (metadata, _, body) = request.into_parts();
            let _charged = charge(admitted.memory(), body_bytes, 32)?;
            run(&admitted, self.read_descendant_probe(
                body, admitted.origin(), Some((&admitted, metadata)), admitted.cancellation(),
            ), RefusalEffect::NotApplied).await??
        } else {
            let peer = PublicCall::of(&request)?;
            let _charged = charge(peer.memory(), body_bytes, 32)?;
            let origin = RequestOrigin { relayed: true, ..Default::default() };
            peer.cancellation().run_until_cancelled(
                self.read_descendant_probe(request.into_inner(), origin, None, peer.cancellation()),
            ).await.ok_or_else(incomplete)??
        };
        let cutoff = page.delivery.cutoff().ok_or_else(relay_read_deadline)?;
        let mut response = Response::new(page.reply);
        set_cutoff(response.metadata_mut(), &cutoff)?;
        page.delivery.handoff(&egress, Some(cutoff))?;
        Ok(response)
    }
}

#[async_trait::async_trait]
impl DescendantBindingReader for MemberProbe {
    async fn probe(&self, descendant: DatabaseId, bindings: &[BindingRef]) -> rtdb_value::error::Result<Vec<DescendantBindingProbe>> {
        let principal = self.admitted.principal();
        let capability = principal.capability().ok_or(ProtectedRowUnreadable)?;
        capability.check(self.service.0.wall.now())?;
        let signer = capability.pool_signer().ok_or_else(|| anomaly(incomplete()))?;
        let mut identity = capability.subject_key().to_vec();
        if let Some(account) = principal.user_id() { identity.extend_from_slice(account.as_bytes()); }
        let mut request = proto::DescendantBindingProbeRequest {
            delegation: None,
            parent_request_digest: Bytes::copy_from_slice(&self.request_digest),
            bindings: bindings.iter().map(binding_ref_to_wire).collect(),
            routed: None,
        };
        let mut delegation = proto::MemberReadDelegation {
            principal: identity.into(),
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
        if page.delivery.cutoff().is_none_or(|cutoff| !cutoff.is_live()) {
            return Err(anomaly(relay_read_deadline()));
        }
        decode(page.reply, bindings).map_err(anomaly)
    }
}

fn encode(results: Vec<DescendantBindingProbe>) -> Result<proto::DescendantBindingProbeReply, Status> {
    let mut basis = None;
    let bindings = results.into_iter().map(|result| {
        let state = match result {
            DescendantBindingProbe::Live { unit, issued, basis: observed } => {
                if basis.as_ref().is_some_and(|basis| basis != &observed) { return Err(incomplete()); }
                basis = Some(observed);
                State::Live(Live { unit: unit.bytes().into(), issued: issued.0 })
            }
            DescendantBindingProbe::Freezing => State::Freezing(proto::Empty {}),
            DescendantBindingProbe::NotLive => State::NotLive(proto::Empty {}),
        };
        Ok(proto::BindingProbeResult { state: Some(state) })
    }).collect::<Result<_, _>>()?;
    let basis = basis.unwrap_or_default().into_iter().map(|(issuer, through)| proto::BindingProbeMark {
        issuer: Bytes::copy_from_slice(&issuer.0), through: through.0,
    }).collect();
    Ok(proto::DescendantBindingProbeReply { bindings, basis })
}

fn decode(
    reply: proto::DescendantBindingProbeReply, bindings: &[BindingRef],
) -> Result<Vec<DescendantBindingProbe>, Status> {
    if reply.bindings.len() != bindings.len() { return Err(incomplete()); }
    let mut basis = BTreeMap::new();
    for mark in reply.basis {
        let issuer = DatabaseId::from_slice(&mark.issuer).ok_or_else(incomplete)?;
        if basis.insert(issuer, Version(mark.through)).is_some() { return Err(incomplete()); }
    }
    reply.bindings.into_iter().zip(bindings).map(|(result, binding)| {
        Ok(match result.state.ok_or_else(incomplete)? {
            State::Live(live) => {
                let unit = BoundUnit::from_bytes(&live.unit).filter(|unit| *unit == binding.intent.unit()).ok_or_else(incomplete)?;
                DescendantBindingProbe::Live { unit, issued: Version(live.issued), basis: basis.clone() }
            }
            State::Freezing(_) => DescendantBindingProbe::Freezing,
            State::NotLive(_) => DescendantBindingProbe::NotLive,
        })
    }).collect()
}

fn anomaly(status: Status) -> Anomaly {
    match status.code() {
        tonic::Code::PermissionDenied | tonic::Code::Unauthenticated => ProtectedRowUnreadable.into(),
        tonic::Code::Unimplemented => {
            let kind = Kind::Unsupported(UnsupportedKind::Unsupported);
            Anomaly::from_code(kind.code(), status.message())
                .with_context("feature", "typed.unit-binding-adoption".into())
        }
        _ => Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "The descendant binding probe could not hold a current member cut"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::erase::binding::BindingIntent;

    #[test]
    fn descendant_probe_missing_receiver_and_transport_failure_are_typed_refusals() {
        let missing = anomaly(Status::unimplemented("No descendant probe receiver"));
        assert!(missing.is(&Kind::Unsupported(UnsupportedKind::Unsupported)));
        for error in [Status::unavailable("connection lost"), Status::unknown("connection reset")] {
            assert_eq!(anomaly(error).code, rtdb_writer::errors::INCOMPLETE);
        }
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
