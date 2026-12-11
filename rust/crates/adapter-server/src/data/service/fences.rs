//! The native fence view of a committed database head.

use bytes::Bytes;
use rtdb_adapter_api::typed::fences::state_to_wire;
use rtdb_typed::fence::{FenceIncarnation, FenceKey, FenceNamespace, FenceRange, FenceRegister, FenceUpper};
use rtdb_value::coord::{DatabaseId, TimedCut};

use super::*;

const MAX_FENCE_PAGE: usize = 1024;

impl DataService {
    pub(super) async fn read_fences(
        &self, request: Request<proto::ReadFencesRequest>,
    ) -> Result<Response<proto::FencePage>, Status> {
        require_features(request.metadata())?;
        let admitted = Admitted::of(&request)?;
        let (metadata, _, body) = request.into_parts();
        let _charged = charge(admitted.memory(), body.encoded_len(), 2)?;
        let namespace = FenceNamespace(body.namespace.as_ref().try_into()
            .map_err(|_| invalid_request_status("A fence namespace is 32 bytes"))?);
        let after = body.after.as_ref().map(|bytes| {
            bytes.as_ref().try_into().map(FenceKey::from_bytes)
                .map_err(|_| invalid_request_status("A fence page cursor is 32 bytes"))
        }).transpose()?;
        let limit = body.limit as usize;
        if !(1..=MAX_FENCE_PAGE).contains(&limit) {
            return Err(invalid_request_status("A fence page limit must be from 1 to 1024"));
        }
        let (call, _held) = match self.at_writer(&admitted, &body.database, body.writer_epoch).await? {
            Placed::Here(call, held) => (call, held),
            Placed::Peer(peer) => {
                let mut client = relay(peer).await?;
                return relayed_reply(run(&admitted, client.read_fences(relayed(&metadata, body)), RefusalEffect::NotApplied).await);
            }
        };
        let refused = |reason| status_from_refusal(
            proto::Refusal::new(reason, RefusalEffect::NotApplied), "Fence read refused",
        );
        crate::protocol::database::admit(call.database_id(), &body.database_id).map_err(refused)?;
        let (cut, incarnation, register) = run(&admitted, call.confirmed_fences(), RefusalEffect::NotApplied).await?
            .map_err(refused)?;
        let page = page(cut, incarnation, &register, namespace, after, limit);
        if page.encoded_len() > MAX_MESSAGE_BYTES {
            return Err(status_from_anomaly(rtdb_value::error::Anomaly::from_code(
                rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(
                    rtdb_value::error::LimitKind::MessageSize,
                )).code(),
                "The fence ranges exceed the reply limit",
            ), RefusalEffect::NotApplied));
        }
        self.check_read(&admitted, call.database())?;
        Ok(Response::new(page))
    }
}

fn page(
    cut: TimedCut, incarnation: FenceIncarnation, register: &FenceRegister, namespace: FenceNamespace,
    after: Option<FenceKey>, limit: usize,
) -> proto::FencePage {
    let mut entries = register.entries().filter(|entry| {
        entry.fence.namespace == namespace && after.is_none_or(|after| entry.fence.key > after)
    });
    let taken = entries.by_ref().take(limit).collect::<Vec<_>>();
    let next = entries.next().and_then(|_| taken.last())
        .map(|last| Bytes::copy_from_slice(&last.fence.key.bytes()));
    let authority = register.authority(namespace);
    let database = DatabaseId(cut.basis.database_id());
    proto::FencePage {
        head: Some(proto::Cut {
            database_id: to_wire(database), position: cut.basis.position(), time_micros: Some(cut.system_time.0),
        }),
        incarnation: Bytes::copy_from_slice(&incarnation.bytes()),
        confirmed: register.confirmations().filter(|confirmation| {
            confirmation.range.namespace == namespace && confirmation.incarnation == incarnation
        }).map(|confirmation| range(confirmation.range, Some(confirmation.incarnation))).collect(),
        sealed: register.seals().filter(|sealed| sealed.namespace == namespace).map(|sealed| range(sealed, None)).collect(),
        fences: taken.into_iter().map(state_to_wire).collect(),
        next,
        stamp_floor: authority.map_or(0, |held| held.floor().generation.get()),
        highest_stamp: authority.and_then(|held| held.highest_stamp())
            .map(|stamp| rtdb_adapter_api::typed::fences::stamp_to_wire(stamp, stamp.issuer().lineage.ledger == database)),
    }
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
        for (key, at) in [(first, 4), (second, 5)] {
            register.raise(FenceId { namespace, key }, FenceValue::at(1).unwrap(), Version(at));
        }
        let one = page(cut, incarnation, &register, namespace, None, 1);
        let two = page(cut, incarnation, &register, namespace, Some(first), 1);
        assert_eq!(one.head.as_ref().unwrap().position, 6);
        assert_eq!(one.incarnation.as_ref(), incarnation.bytes());
        assert_eq!(one.confirmed.len(), 1);
        assert_eq!(one.confirmed[0].incarnation.as_deref(), Some(incarnation.bytes().as_slice()));
        assert_eq!(one.fences[0].raised_at, 4);
        assert_eq!(one.next.as_deref(), Some(first.bytes().as_slice()));
        assert_eq!(two.fences[0].raised_at, 5);
        assert_eq!(two.next, None);
    }
}
