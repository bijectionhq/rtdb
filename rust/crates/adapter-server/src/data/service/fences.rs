//! The native fence view of a committed database head.

#[path = "fences_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fences_step;

use bytes::Bytes;
use rtdb_adapter_api::typed::fences::state_to_wire;
use rtdb_database::delivery::cleared::{Cleared, NoErasable};
use rtdb_cell_records::fences::{FenceEnrollment, FenceEnrollmentStatus};
use rtdb_typed::fence::{FenceActor, FenceIncarnation, FenceKey, FenceNamespace, FenceRange, FenceRegister, FenceUpper};
use rtdb_value::{coord::{DatabaseId, TimedCut}, page::{Page, PageSize}};

use crate::protocol::ingress_step::WriterRead;
use super::*;

const MAX_FENCE_PAGE: usize = 1024;
const MAX_ENROLLMENT_PAGE: usize = 256;

impl DataService {
    pub(super) async fn swap_fence_lineage(
        &self, request: Request<proto::SwapFenceLineageRequest>,
    ) -> Result<Response<proto::SwapFenceLineageReply>, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::SwapFenceLineage, status);
        let after = |status| WriteStatus::of_handler(Verb::SwapFenceLineage, status);
        let UnaryRequest { admitted, metadata, body, controls, .. } = self.unary_request(request, UnaryBudget::Uncharged).map_err(before)?;
        let _charged = charge(admitted.memory(), body.encoded_len(), 2).map_err(before)?;
        let lineage = crate::protocol::fences::lineage_name(&body.lineage).map_err(before)?;
        let proposal = crate::protocol::fences::proposal(&body).map_err(before)?;
        let heads = self.heads(&admitted, None).map_err(before)?;
        let actor = heads.fence_actor().map_err(|error| before(pre(error)))?;
        let namespace = heads.fence_namespace(&lineage).map_err(|error| before(pre(error)))?;
        let refused = |why| before(refusal(Verb::SwapFenceLineage, why, "Fence lineage swap refused"));
        let name = run_until(&admitted, self.0.monotonic.as_ref(), controls.deadline, heads.fence_ledger_name(proposal.next.ledger), RefusalEffect::NotApplied)
            .await.map_err(before)?.map_err(refused)?;
        let (call, _held) = match self.writer(&admitted, &name, None, WriterVerb::SwapFenceLineage).await.map_err(before)? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                return relay_unary(Verb::SwapFenceLineage, &admitted, self.0.monotonic.as_ref(), controls.deadline, peer, &metadata, body,
                    |mut client, request| async move { client.swap_fence_lineage(request).await },
                ).await.map_err(after);
            }
        };
        let change = call.permit_change().map_err(refused)?;
        let permit = call.permit_lineage_swap(change).map_err(refused)?;
        crate::protocol::database::admit(call.database_id(), &proposal.next.ledger.0).map_err(refused)?;
        self.check(&admitted, call.database(), RefusalEffect::NotApplied).map_err(before)?;
        run(&admitted, call.bound_scope(), RefusalEffect::NotApplied).await.map_err(before)?.map_err(refused)?;
        let effect = relay_effect(Verb::SwapFenceLineage);
        let own = self.fence_lineage(&admitted).map_err(before)?;
        let swap = run(&admitted, own.swap_fence_lineage(permit, &lineage, &proposal, call.database().placed()), effect)
            .await.map_err(after)?.map_err(|error| WriteStatus::answered(Verb::SwapFenceLineage, error))?;
        Ok(Response::new(crate::protocol::fences::reply(actor, namespace, swap)))
    }

    /// The caller's own stable fence actor digest in this node's cell. The request names nothing, so the digest is
    /// always the authenticated principal's, and reading it grants no authority.
    pub(super) async fn read_fence_actor(
        &self, request: Request<proto::ReadFenceActorRequest>,
    ) -> Result<Response<proto::ReadFenceActorReply>, Status> {
        let UnaryRequest { admitted, .. } = self.unary_request(request, UnaryBudget::Uncharged)?;
        let actor = self.heads(&admitted, None)?.fence_actor()
            .map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
        Ok(Response::new(proto::ReadFenceActorReply { fence_actor: crate::protocol::fences::actor_to_wire(actor) }))
    }

    pub(super) async fn list_fence_enrollments(
        &self, request: Request<proto::ListFenceEnrollmentsRequest>,
    ) -> Result<Response<proto::ListFenceEnrollmentsReply>, Status> {
        let request = self.unary_request(request, UnaryBudget::Message(2))?;
        let lineage = crate::protocol::fences::lineage_name(&request.body.lineage)?;
        let after = request.body.after.as_deref().map(enrollment_cursor).transpose()?;
        let limit = request.body.limit as usize;
        if !page_fits(limit, MAX_ENROLLMENT_PAGE) {
            return Err(invalid_request_status("An enrollment page limit must be from 1 to 256"));
        }
        self.released_directory(Verb::ListFenceEnrollments, request, move |heads, _| async move {
            let actor = heads.fence_actor().map_err(pre)?;
            let (entries, release) = heads.fence_enrollments(
                &lineage, after, PageSize(limit).ask(), self.0.monotonic.as_ref(), self.0.wall.as_ref(),
            ).await.map_err(pre)?;
            Ok(UnaryAnswer::cleared(Cleared::unerasable(enrollment_page(entries, limit, actor), NoErasable::FenceEnrollments), release))
        }).await
    }

    pub(super) async fn read_fences(
        &self, request: Request<proto::ReadFencesRequest>,
    ) -> Result<Response<proto::FencePage>, Status> {
        let request = self.unary_request(request, UnaryBudget::Message(2))?;
        let body = &request.body;
        let namespace = FenceNamespace(body.namespace.as_ref().try_into()
            .map_err(|_| invalid_request_status("A fence namespace is 32 bytes"))?);
        let after = body.after.as_ref().map(|bytes| {
            bytes.as_ref().try_into().map(FenceKey::from_bytes)
                .map_err(|_| invalid_request_status("A fence page cursor is 32 bytes"))
        }).transpose()?;
        let limit = body.limit as usize;
        if !page_fits(limit, MAX_FENCE_PAGE) {
            return Err(invalid_request_status("A fence page limit must be from 1 to 1024"));
        }
        self.unary_writer_read(
            WriterRead::ReadFences, request, |body| (&body.database, body.writer_epoch, &body.database_id), "Fence read refused",
            move |call, _, admitted| async move {
                let refused = |why| refusal(Verb::ReadFences, why, "Fence read refused");
                let (cut, incarnation, register) = call.confirmed_fences().await.map_err(refused)?;
                let page = page(cut, incarnation, &register, namespace, after, limit);
                if !fences_step::reply_fits(page.encoded_len(), MAX_MESSAGE_BYTES) {
                    return Err(status_from_anomaly(rtdb_value::error::Anomaly::from_code(
                        rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(
                            rtdb_value::error::LimitKind::MessageSize,
                        )).code(),
                        "The fence ranges exceed the reply limit",
                    ), RefusalEffect::NotApplied));
                }
                let release = read_release(&admitted, &call).await?;
                Ok(UnaryAnswer::cleared(Cleared::unerasable(page, NoErasable::FenceRegister), release))
            },
            |mut client, request| async move { client.read_fences(request).await },
        ).await
    }
}

fn enrollment_cursor(wire: &[u8]) -> Result<FenceEnrollment, Status> {
    let Some((ledger, database)) = fences_step::read_cursor(wire) else {
        return Err(invalid_request_status("An enrollment cursor is 32 bytes"));
    };
    Ok(FenceEnrollment { ledger: DatabaseId(ledger), database: DatabaseId(database) })
}

/// `entries` were read one past `limit`.
fn enrollment_page(entries: Vec<FenceEnrollmentStatus>, limit: usize, actor: FenceActor) -> proto::ListFenceEnrollmentsReply {
    let page = Page::cut(entries, PageSize(limit));
    let next = page.resume().map(|last| {
        Bytes::from(fences_step::enrollment_key(&last.enrollment.ledger.0, &last.enrollment.database.0))
    });
    proto::ListFenceEnrollmentsReply {
        enrollments: page.into_items().into_iter().map(|status| proto::Enrollment {
            ledger_id: to_wire(status.enrollment.ledger),
            database_id: to_wire(status.enrollment.database),
            name: status.name,
            disposed: status.disposed,
        }).collect(),
        next,
        fence_actor: crate::protocol::fences::actor_to_wire(actor),
    }
}

fn page(
    cut: TimedCut, incarnation: FenceIncarnation, register: &FenceRegister, namespace: FenceNamespace,
    after: Option<FenceKey>, limit: usize,
) -> proto::FencePage {
    let size = PageSize(limit);
    let listed = Page::cut(register.entries().filter(|entry| {
        fences_step::listed(
            fences_step::same_namespace(&entry.fence.namespace.0, &namespace.0),
            after.map(|after| entry.fence.key > after),
        )
    }).take(size.ask()).collect(), size);
    let next = listed.resume().map(|last| Bytes::copy_from_slice(&last.fence.key.bytes()));
    let authority = register.authority(namespace);
    let database = DatabaseId(cut.basis.database_id());
    proto::FencePage {
        head: Some(proto::Cut {
            database_id: to_wire(database), position: Some(cut.basis.position()), time_micros: Some(cut.system_time.0),
        }),
        incarnation: Bytes::copy_from_slice(&incarnation.bytes()),
        confirmed: register.confirmations().filter(|confirmation| {
            fences_step::current_confirmation(
                fences_step::same_namespace(&confirmation.range.namespace.0, &namespace.0),
                (u128::from_be_bytes(confirmation.incarnation.database.0), confirmation.incarnation.marker.0),
                (u128::from_be_bytes(incarnation.database.0), incarnation.marker.0),
            )
        }).map(|confirmation| range(confirmation.range, Some(confirmation.incarnation))).collect(),
        sealed: register.seals().filter(|sealed| fences_step::same_namespace(&sealed.namespace.0, &namespace.0)).map(|sealed| range(sealed, None)).collect(),
        fences: listed.into_items().into_iter().map(state_to_wire).collect(),
        next,
        stamp_floor: fences_step::stamp_floor(authority.map(|held| held.floor().generation.get())),
        highest_stamp: authority.and_then(|held| held.highest_stamp())
            .map(|stamp| rtdb_adapter_api::typed::fences::stamp_to_wire(stamp, fences_step::local_ledger(
                u128::from_be_bytes(stamp.issuer().lineage.ledger.0), u128::from_be_bytes(database.0),
            ))),
        listed: None,
    }.counted()
}

fn range(range: FenceRange, incarnation: Option<FenceIncarnation>) -> proto::FenceRange {
    proto::FenceRange {
        namespace: Bytes::copy_from_slice(&range.namespace.0),
        from: Bytes::copy_from_slice(&range.span.from().bytes()),
        to: match range.span.upper() {
            FenceUpper::To(to) => Bytes::copy_from_slice(&to.bytes()),
            FenceUpper::IdEnd => Bytes::new(),
        },
        raised_at: range.raised_at.0,
        incarnation: incarnation.map(|incarnation| Bytes::copy_from_slice(&incarnation.bytes())),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_typed::fence::{FenceId, FenceLineage, FenceValue};
    use rtdb_value::{coord::{Cut, Version}, timestamp::Timestamp};

    use super::*;

    #[test]
    fn fence_enrollment_list_resumes_after_the_last_returned_pair() {
        let first = FenceEnrollment { ledger: DatabaseId([3; 16]), database: DatabaseId([4; 16]) };
        let second = FenceEnrollment { database: DatabaseId([5; 16]), ..first };
        let listed = enrollment_page(vec![
            FenceEnrollmentStatus { enrollment: first, name: Some("first".into()), disposed: true },
            FenceEnrollmentStatus { enrollment: second, name: None, disposed: false },
        ], 1, FenceActor::new([6; 32]));
        assert_eq!(enrollment_cursor(listed.next.as_deref().unwrap()).unwrap(), first);
        assert_eq!(listed.enrollments.len(), 1);
        assert_eq!(listed.enrollments[0].name.as_deref(), Some("first"));
        assert!(listed.enrollments[0].disposed);
        assert_eq!(listed.fence_actor.as_ref(), &[6; 32], "the listing names the actor whose lineage it lists");
        assert!(enrollment_cursor(&[0; 31]).is_err());
        assert!(enrollment_cursor(&[0; 33]).is_err());
        let last = enrollment_page(vec![
            FenceEnrollmentStatus { enrollment: second, name: None, disposed: false },
        ], 1, FenceActor::new([6; 32]));
        assert!(last.next.is_none());
    }

    #[test]
    fn enrollment_cursor_wire_order_is_ledger_then_database() {
        let wire: Vec<u8> = (0..32).collect();
        let entry = enrollment_cursor(&wire).unwrap();
        let (ledger, database) = wire.split_at(16);
        assert_eq!(entry.ledger.0.as_slice(), ledger);
        assert_eq!(entry.database.0.as_slice(), database);
        assert_eq!(fences_step::enrollment_key(&entry.ledger.0, &entry.database.0), wire);
    }

    #[test]
    fn read_fences_pages_committed_values_and_only_the_current_confirmations() {
        let database = DatabaseId([4; 16]);
        let lineage = FenceLineage::first(database);
        let namespace = FenceNamespace([5; 32]);
        let incarnation = FenceIncarnation { database, marker: Version(2) };
        let cut = TimedCut { basis: Cut::new(database.0, 6), system_time: Timestamp(10) };
        let first = FenceKey { lineage, slot: 1 };
        let second = FenceKey { lineage, slot: 2 };
        let mut register = FenceRegister::default();
        register.confirm(namespace, lineage, incarnation, Version(3));
        register.confirm(namespace, FenceLineage { epoch: 1, ..lineage },
            FenceIncarnation { marker: Version(1), ..incarnation }, Version(1));
        register.confirm(namespace, FenceLineage { epoch: 2, ..lineage },
            FenceIncarnation { database: DatabaseId([6; 16]), ..incarnation }, Version(2));
        register.confirm(FenceNamespace([7; 32]), lineage, incarnation, Version(3));
        for (key, at) in [(first, 4), (second, 5)] {
            register.raise(FenceId { namespace, key }, FenceValue::at(1).unwrap(), Version(at));
        }
        let one = page(cut, incarnation, &register, namespace, None, 1);
        let two = page(cut, incarnation, &register, namespace, Some(first), 1);
        assert_eq!(one.head.as_ref().unwrap().position.unwrap(), 6);
        assert_eq!(one.incarnation.as_ref(), incarnation.bytes());
        assert_eq!(one.confirmed.len(), 1);
        assert_eq!(one.confirmed[0].incarnation.as_deref(), Some(incarnation.bytes().as_slice()));
        assert_eq!(one.fences[0].raised_at, 4);
        assert_eq!(one.next.as_deref(), Some(first.bytes().as_slice()));
        assert_eq!(two.fences[0].raised_at, 5);
        assert_eq!(two.next, None);
    }
}
