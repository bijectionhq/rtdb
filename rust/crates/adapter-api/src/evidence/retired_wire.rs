//! Reject retired custody state before Prost can discard it from a reply.

use std::{any::TypeId, marker::PhantomData};

use bytes::Buf;
use prost::{Message, encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field}};
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder};

use crate::{cell::v1 as cell, data::v1 as data};

struct WireFields {
    retired: &'static [u32],
    nested: &'static [(u32, &'static WireFields)],
}

const CUT_CERTIFICATE: WireFields = WireFields { retired: &[2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 14], nested: &[] };
const REFUSAL_RESCOPE: WireFields = WireFields { retired: &[], nested: &[(4, &CUT_CERTIFICATE)] };
const REFUSAL_GONE: WireFields = WireFields { retired: &[], nested: &[(2, &REFUSAL_RESCOPE)] };
const REFUSAL_REGISTRY_OWNER_EVIDENCE: WireFields = WireFields { retired: &[2, 3], nested: &[] };
const REFUSAL: WireFields = WireFields { retired: &[125, 126, 128, 130, 131, 132, 133, 134, 139, 140], nested: &[(28, &REFUSAL_GONE), (135, &REFUSAL_REGISTRY_OWNER_EVIDENCE)] };
const FORK_BIRTH_EVIDENCE: WireFields = WireFields { retired: &[], nested: &[(3, &CUT_CERTIFICATE)] };
const BIRTH_EVIDENCE: WireFields = WireFields { retired: &[], nested: &[(2, &FORK_BIRTH_EVIDENCE)] };
const CREATED: WireFields = WireFields { retired: &[], nested: &[(4, &BIRTH_EVIDENCE)] };
const SERVING_SCOPE_REPLY: WireFields = WireFields { retired: &[], nested: &[(2, &REFUSAL)] };
const DISCARDED_FORK_HEAD: WireFields = WireFields { retired: &[], nested: &[(4, &FORK_BIRTH_EVIDENCE)] };
const FORK_DISCARDED: WireFields = WireFields { retired: &[], nested: &[(8, &DISCARDED_FORK_HEAD)] };
const FORKED: WireFields = WireFields { retired: &[], nested: &[(7, &FORK_BIRTH_EVIDENCE)] };
const RESTORABLE_FLOOR: WireFields = WireFields { retired: &[], nested: &[(4, &FORK_BIRTH_EVIDENCE)] };
const HEAD_EVIDENCE: WireFields = WireFields { retired: &[], nested: &[(6, &REFUSAL), (10, &RESTORABLE_FLOOR), (11, &BIRTH_EVIDENCE)] };
const HEADS_READ: WireFields = WireFields { retired: &[], nested: &[(1, &HEAD_EVIDENCE)] };
const READ_CUT_EVIDENCE: WireFields = WireFields { retired: &[], nested: &[(4, &CUT_CERTIFICATE)] };
const SUSPENSION_RECEIPT: WireFields = WireFields { retired: &[], nested: &[(4, &READ_CUT_EVIDENCE)] };
const RESUMPTION_RECEIPT: WireFields = WireFields { retired: &[], nested: &[(1, &SUSPENSION_RECEIPT)] };
const POOL_WATCH_LIFECYCLE: WireFields = WireFields { retired: &[], nested: &[(4, &SUSPENSION_RECEIPT), (5, &RESUMPTION_RECEIPT), (8, &FORK_BIRTH_EVIDENCE)] };
const POOL_WATCH_CHANGE: WireFields = WireFields { retired: &[], nested: &[(9, &POOL_WATCH_LIFECYCLE)] };
const POOL_HEAD_REPLAY_PAGE: WireFields = WireFields { retired: &[], nested: &[(3, &POOL_WATCH_CHANGE)] };
const POOL_WATCH_PAGE: WireFields = WireFields { retired: &[], nested: &[(2, &POOL_WATCH_CHANGE), (4, &POOL_WATCH_LIFECYCLE)] };
const POOL_WATCH_REPLY: WireFields = WireFields { retired: &[], nested: &[(1, &POOL_WATCH_PAGE), (2, &REFUSAL)] };
const RESTORE_CHAIN_PAGE: WireFields = WireFields { retired: &[], nested: &[(4, &RESTORABLE_FLOOR), (5, &FORK_BIRTH_EVIDENCE)] };
const RESTORE_CUT_EVIDENCE: WireFields = WireFields { retired: &[], nested: &[(4, &READ_CUT_EVIDENCE), (5, &FORK_BIRTH_EVIDENCE)] };
const RESTORE_MARKER_EVIDENCE: WireFields = WireFields { retired: &[], nested: &[(2, &READ_CUT_EVIDENCE)] };
const RESTORE_DONE: WireFields = WireFields { retired: &[], nested: &[(5, &RESTORE_CUT_EVIDENCE), (6, &RESTORE_MARKER_EVIDENCE), (11, &CUT_CERTIFICATE)] };
const SUBSCRIPTION_RESCAN: WireFields = WireFields { retired: &[], nested: &[(1, &REFUSAL)] };
const SUBSCRIPTION_EVENT: WireFields = WireFields { retired: &[], nested: &[(6, &SUBSCRIPTION_RESCAN)] };
const OWNER_COMPLETE_THROUGH: WireFields = WireFields { retired: &[7, 8, 9], nested: &[(5, &CUT_CERTIFICATE)] };
const ROW_CHANGE_PAGE: WireFields = WireFields { retired: &[13, 14, 15], nested: &[(11, &CUT_CERTIFICATE), (12, &OWNER_COMPLETE_THROUGH)] };
const INTEREST_REFUSED: WireFields = WireFields { retired: &[], nested: &[(2, &REFUSAL)] };
const INTEREST_ENDED: WireFields = WireFields { retired: &[], nested: &[(2, &REFUSAL)] };
const WITNESS_INVALIDATED: WireFields = WireFields { retired: &[3, 4], nested: &[] };
const AUTHORITY_REFUSED: WireFields = WireFields { retired: &[], nested: &[(2, &REFUSAL)] };
const AUTHORITY_ENDED: WireFields = WireFields { retired: &[], nested: &[(2, &REFUSAL)] };
const FAMILY_MEMBER_PAGE_REPLY: WireFields = WireFields { retired: &[4, 9], nested: &[] };
const FAMILY_SCAN_RESULT: WireFields = WireFields { retired: &[], nested: &[(1, &FAMILY_MEMBER_PAGE_REPLY)] };
const FAMILY_SCAN_COMMAND: WireFields = WireFields { retired: &[], nested: &[(2, &FAMILY_SCAN_RESULT)] };
const READ_FOOTPRINT: WireFields = WireFields { retired: &[9, 10], nested: &[] };
const ANSWER_ROWS: WireFields = WireFields { retired: &[], nested: &[(4, &READ_FOOTPRINT)] };
const ANSWER_NEAREST: WireFields = WireFields { retired: &[], nested: &[(3, &READ_FOOTPRINT)] };
const ANSWER_FUSED_COMPONENT: WireFields = WireFields { retired: &[], nested: &[(1, &READ_FOOTPRINT)] };
const ANSWER_FUSED: WireFields = WireFields { retired: &[], nested: &[(3, &READ_FOOTPRINT), (4, &ANSWER_FUSED_COMPONENT)] };
const ANSWER_SECTION_PAGE: WireFields = WireFields { retired: &[], nested: &[(1, &ANSWER_ROWS)] };
const ANSWER: WireFields = WireFields { retired: &[], nested: &[(1, &ANSWER_ROWS), (4, &ANSWER_ROWS), (5, &ANSWER_NEAREST), (21, &ANSWER_FUSED), (23, &ANSWER_SECTION_PAGE), (22, &READ_FOOTPRINT)] };
const READ_PAGE: WireFields = WireFields { retired: &[14, 15], nested: &[(2, &ANSWER), (4, &READ_CUT_EVIDENCE)] };
const READ_REPLY: WireFields = WireFields { retired: &[], nested: &[(1, &READ_PAGE), (2, &REFUSAL)] };
const FAMILY_SCAN_FINISHED: WireFields = WireFields { retired: &[], nested: &[(1, &READ_REPLY)] };
const LOGICAL_CENSUS_ENTRY: WireFields = WireFields { retired: &[], nested: &[(3, &REFUSAL)] };
const LOGICAL_CENSUSES: WireFields = WireFields { retired: &[], nested: &[(1, &LOGICAL_CENSUS_ENTRY)] };
const RETAINED_FOOTPRINT_ENTRY: WireFields = WireFields { retired: &[], nested: &[(3, &REFUSAL)] };
const RETAINED_FOOTPRINTS: WireFields = WireFields { retired: &[], nested: &[(1, &RETAINED_FOOTPRINT_ENTRY)] };
const INDEXED_SEALED_CHANGES_PAGE: WireFields = WireFields { retired: &[], nested: &[(1, &ROW_CHANGE_PAGE)] };
const SEALED_CHANGES_REGISTRY_CHANGED: WireFields = WireFields { retired: &[], nested: &[(1, &INDEXED_SEALED_CHANGES_PAGE)] };

fn reply_fields<R: 'static>() -> Option<&'static WireFields> {
    let reply = TypeId::of::<R>();
    macro_rules! fields_for {
        ($($ty:path => $fields:expr,)*) => {
            $(if reply == TypeId::of::<$ty>() { return Some($fields); })*
        };
    }
    fields_for! {
        cell::ArmedDeadlinesReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        cell::AttachReply => &WireFields { retired: &[], nested: &[(1, &CREATED), (2, &REFUSAL)] },
        cell::ServingScopeReply => &SERVING_SCOPE_REPLY,
        cell::ConfirmScopesReply => &WireFields { retired: &[], nested: &[(1, &SERVING_SCOPE_REPLY)] },
        cell::CreateReply => &WireFields { retired: &[], nested: &[(1, &CREATED), (2, &REFUSAL)] },
        cell::DropReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        cell::FeedPositionReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        cell::FiredDeadlinesReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        cell::ForkDiscardReply => &WireFields { retired: &[], nested: &[(1, &FORK_DISCARDED), (2, &REFUSAL)] },
        cell::ForkFilterOpeningReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        cell::ForkReply => &WireFields { retired: &[], nested: &[(1, &FORKED), (2, &REFUSAL)] },
        cell::GrantRootsReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        cell::HeadsReply => &WireFields { retired: &[], nested: &[(1, &HEADS_READ), (2, &REFUSAL)] },
        cell::PoolEnvelopeReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        cell::PoolHeadReplayReply => &WireFields { retired: &[], nested: &[(1, &POOL_HEAD_REPLAY_PAGE), (2, &REFUSAL)] },
        cell::PoolWatchReply => &POOL_WATCH_REPLY,
        cell::ReadSuspensionReply => &WireFields { retired: &[], nested: &[(2, &SUSPENSION_RECEIPT), (3, &REFUSAL)] },
        cell::RestoreChainReply => &WireFields { retired: &[], nested: &[(1, &RESTORE_CHAIN_PAGE), (2, &REFUSAL)] },
        cell::RestoreReply => &WireFields { retired: &[], nested: &[(1, &RESTORE_DONE), (2, &REFUSAL)] },
        cell::ResumeReply => &WireFields { retired: &[], nested: &[(1, &RESUMPTION_RECEIPT), (2, &REFUSAL)] },
        cell::RetirePoolReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        cell::RotateGrantRootReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        cell::RouteChangesReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        cell::RouteReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        cell::RouteSnapshotReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        cell::SealTerminalReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        cell::SealsAfterReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        cell::SuspendReply => &WireFields { retired: &[], nested: &[(1, &SUSPENSION_RECEIPT), (2, &REFUSAL)] },
        cell::WatchSessionReply => &WireFields { retired: &[], nested: &[(4, &SUBSCRIPTION_EVENT), (5, &REFUSAL), (6, &POOL_WATCH_REPLY)] },
        data::ChangesReply => &WireFields { retired: &[], nested: &[(1, &ROW_CHANGE_PAGE), (2, &REFUSAL), (5, &INTEREST_REFUSED), (8, &INTEREST_ENDED), (11, &WITNESS_INVALIDATED), (17, &AUTHORITY_REFUSED), (19, &AUTHORITY_ENDED)] },
        data::EraseStatusReply => &WireFields { retired: &[], nested: &[(3, &REFUSAL)] },
        data::FamilyMemberPageReply => &FAMILY_MEMBER_PAGE_REPLY,
        data::ReadReply => &READ_REPLY,
        data::FamilyScanStep => &WireFields { retired: &[], nested: &[(2, &FAMILY_SCAN_FINISHED)] },
        data::HandoffReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        data::LogicalCensusReply => &WireFields { retired: &[], nested: &[(4, &LOGICAL_CENSUSES), (5, &REFUSAL)] },
        data::OwnerCounterPage => &WireFields { retired: &[4, 9], nested: &[] },
        data::PendingRowDuesReply => &WireFields { retired: &[], nested: &[(3, &REFUSAL)] },
        data::PinFeedReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        data::PlaceCensusReply => &WireFields { retired: &[6, 7], nested: &[] },
        data::RaiseFloorReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        data::ReadGlobalGenerationsReply => &WireFields { retired: &[], nested: &[(4, &READ_CUT_EVIDENCE)] },
        data::ReleaseFeedPinReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        data::RestorableFloorsReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        data::RetainedFloorReply => &WireFields { retired: &[], nested: &[(2, &REFUSAL)] },
        data::RetainedFootprintReply => &WireFields { retired: &[], nested: &[(1, &RETAINED_FOOTPRINTS), (2, &REFUSAL)] },
        data::SealedChangesReply => &WireFields { retired: &[], nested: &[(1, &ROW_CHANGE_PAGE), (2, &REFUSAL), (4, &INDEXED_SEALED_CHANGES_PAGE), (5, &SEALED_CHANGES_REGISTRY_CHANGED)] },
        data::SealedReadReply => &WireFields { retired: &[], nested: &[(1, &READ_PAGE), (2, &REFUSAL)] },
        data::SubmitReply => &WireFields { retired: &[], nested: &[(3, &REFUSAL)] },
    }
    None
}

fn check(mut bytes: &[u8], schema: &WireFields) -> Result<(), Status> {
    let malformed = |error: prost::DecodeError| Status::invalid_argument(error.to_string());
    while !bytes.is_empty() {
        let (tag, wire) = decode_key(&mut bytes).map_err(malformed)?;
        if schema.retired.contains(&tag) {
            return Err(Status::invalid_argument("Evidence carries a retired custody field"));
        }
        let nested = schema.nested.iter().find(|(field, _)| *field == tag);
        if let (WireType::LengthDelimited, Some((_, nested))) = (wire, nested) {
            let length = usize::try_from(decode_varint(&mut bytes).map_err(malformed)?)
                .map_err(|_| Status::invalid_argument("Evidence message is too large"))?;
            let (body, rest) = bytes.split_at_checked(length)
                .ok_or_else(|| Status::invalid_argument("Evidence message is truncated"))?;
            check(body, nested)?;
            bytes = rest;
        } else {
            skip_field(wire, tag, &mut bytes, DecodeContext::default()).map_err(malformed)?;
        }
    }
    Ok(())
}

pub fn decode_refusal(bytes: &[u8]) -> Result<data::Refusal, Status> {
    check(bytes, &REFUSAL)?;
    data::Refusal::decode(bytes).map_err(|error| Status::invalid_argument(error.to_string()))
}

pub fn check_family_scan_command(bytes: &[u8]) -> Result<(), Status> {
    check(bytes, &FAMILY_SCAN_COMMAND)
}

pub(crate) struct CheckedReplyCodec<W, R>(ProstCodec<W, R>);

impl<W, R> Default for CheckedReplyCodec<W, R> {
    fn default() -> Self { Self(ProstCodec::new()) }
}

impl<W: Message + Send + 'static, R: Message + Default + Send + 'static> Codec for CheckedReplyCodec<W, R> {
    type Encode = W;
    type Decode = R;
    type Encoder = ProstEncoder<W>;
    type Decoder = CheckedReply<R>;

    fn encoder(&mut self) -> Self::Encoder { self.0.encoder() }

    fn decoder(&mut self) -> Self::Decoder {
        CheckedReply { fields: reply_fields::<R>(), message: PhantomData }
    }
}

pub(crate) struct CheckedReply<R> {
    fields: Option<&'static WireFields>,
    message: PhantomData<R>,
}

impl<R: Message + Default> Decoder for CheckedReply<R> {
    type Item = R;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> Result<Option<R>, Status> {
        let decoded = if let Some(fields) = self.fields {
            let bytes = frame.copy_to_bytes(frame.remaining());
            check(&bytes, fields)?;
            R::decode(bytes)
        } else {
            R::decode(frame)
        };
        decoded.map(Some).map_err(|error| Status::invalid_argument(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::encoding::bytes::encode;

    #[test]
    fn retired_fields_cannot_turn_into_absence_on_relay() {
        let mut footprint = Vec::new();
        encode(10, &Vec::new(), &mut footprint);
        let mut answer = Vec::new();
        encode(22, &footprint, &mut answer);
        let mut page = Vec::new();
        encode(2, &answer, &mut page);
        let mut reply = Vec::new();
        encode(1, &page, &mut reply);
        assert!(data::ReadReply::decode(reply.as_slice()).is_ok());
        assert!(check(&reply, reply_fields::<data::ReadReply>().unwrap()).is_err());
        let mut registry_owner = Vec::new();
        encode(3, &Vec::new(), &mut registry_owner);
        let mut refusal = Vec::new();
        encode(135, &registry_owner, &mut refusal);
        assert!(decode_refusal(&refusal).is_err());
    }
}
