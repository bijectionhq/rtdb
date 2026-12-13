//! Reject retired custody state and admit critical dependency observations at the reply boundary.

use std::{any::TypeId, marker::PhantomData};

use bytes::Buf;
use prost::{Message, encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field}};
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder};

use super::certificate::CutVerifier;
use crate::{cell::v1 as cell, data::v1 as data};

type AdmitReply = fn(&[u8], Option<&'static dyn CutVerifier>) -> Result<(), Status>;

struct WireFields {
    retired: &'static [u32],
    nested: &'static [(u32, &'static WireFields)],
    admit: Option<AdmitReply>,
}

impl WireFields {
    const fn new(retired: &'static [u32], nested: &'static [(u32, &'static WireFields)]) -> Self {
        Self { retired, nested, admit: None }
    }

    const fn admitting(self, admit: AdmitReply) -> Self {
        Self { admit: Some(admit), ..self }
    }
}

macro_rules! admit_reply {
    ($ty:ty) => {
        |bytes, verifier| {
            let reply = <$ty>::decode(bytes).map_err(malformed_reply)?;
            reply.admitted_edep(verifier).map(drop).map_err(crate::status::edep_refusal)
        }
    };
}

const CUT_CERTIFICATE: WireFields = WireFields::new(&[2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 14], &[]);
const REFUSAL_RESCOPE: WireFields = WireFields::new(&[], &[(4, &CUT_CERTIFICATE)]);
const REFUSAL_GONE: WireFields = WireFields::new(&[], &[(2, &REFUSAL_RESCOPE)]);
const REFUSAL_REGISTRY_OWNER_EVIDENCE: WireFields = WireFields::new(&[2, 3], &[]);
const REFUSAL: WireFields = WireFields::new(&[125, 126, 128, 130, 131, 132, 133, 134, 139, 140], &[(28, &REFUSAL_GONE), (135, &REFUSAL_REGISTRY_OWNER_EVIDENCE)])
    .admitting(admit_reply!(data::Refusal));
const FORK_BIRTH_EVIDENCE: WireFields = WireFields::new(&[], &[(3, &CUT_CERTIFICATE)]);
const BIRTH_EVIDENCE: WireFields = WireFields::new(&[], &[(2, &FORK_BIRTH_EVIDENCE)]);
const CREATED: WireFields = WireFields::new(&[], &[(4, &BIRTH_EVIDENCE)]);
const SERVING_SCOPE_REPLY: WireFields = WireFields::new(&[], &[(2, &REFUSAL)]);
const DISCARDED_FORK_HEAD: WireFields = WireFields::new(&[], &[(4, &FORK_BIRTH_EVIDENCE)]);
const FORK_DISCARDED: WireFields = WireFields::new(&[], &[(8, &DISCARDED_FORK_HEAD)]);
const FORKED: WireFields = WireFields::new(&[], &[(7, &FORK_BIRTH_EVIDENCE)]);
const RESTORABLE_FLOOR: WireFields = WireFields::new(&[], &[(4, &FORK_BIRTH_EVIDENCE)]);
const HEAD_EVIDENCE: WireFields = WireFields::new(&[], &[(6, &REFUSAL), (10, &RESTORABLE_FLOOR), (11, &BIRTH_EVIDENCE)]);
const HEADS_READ: WireFields = WireFields::new(&[], &[(1, &HEAD_EVIDENCE)]);
const READ_CUT_EVIDENCE: WireFields = WireFields::new(&[], &[(4, &CUT_CERTIFICATE)]);
const SUSPENSION_RECEIPT: WireFields = WireFields::new(&[], &[(4, &READ_CUT_EVIDENCE)]);
const RESUMPTION_RECEIPT: WireFields = WireFields::new(&[], &[(1, &SUSPENSION_RECEIPT)]);
const POOL_WATCH_LIFECYCLE: WireFields = WireFields::new(&[], &[(4, &SUSPENSION_RECEIPT), (5, &RESUMPTION_RECEIPT), (8, &FORK_BIRTH_EVIDENCE)]);
const POOL_WATCH_CHANGE: WireFields = WireFields::new(&[], &[(9, &POOL_WATCH_LIFECYCLE)]);
const POOL_HEAD_REPLAY_PAGE: WireFields = WireFields::new(&[], &[(3, &POOL_WATCH_CHANGE)]);
const POOL_WATCH_PAGE: WireFields = WireFields::new(&[], &[(2, &POOL_WATCH_CHANGE), (4, &POOL_WATCH_LIFECYCLE)]);
const POOL_WATCH_REPLY: WireFields = WireFields::new(&[], &[(1, &POOL_WATCH_PAGE), (2, &REFUSAL)]);
const RESTORE_CHAIN_PAGE: WireFields = WireFields::new(&[], &[(4, &RESTORABLE_FLOOR), (5, &FORK_BIRTH_EVIDENCE)]);
const RESTORE_CUT_EVIDENCE: WireFields = WireFields::new(&[], &[(4, &READ_CUT_EVIDENCE), (5, &FORK_BIRTH_EVIDENCE)]);
const RESTORE_MARKER_EVIDENCE: WireFields = WireFields::new(&[], &[(2, &READ_CUT_EVIDENCE)]);
const RESTORE_DONE: WireFields = WireFields::new(&[], &[(5, &RESTORE_CUT_EVIDENCE), (6, &RESTORE_MARKER_EVIDENCE), (11, &CUT_CERTIFICATE)]);
const SUBSCRIPTION_RESCAN: WireFields = WireFields::new(&[], &[(1, &REFUSAL)]);
const SUBSCRIPTION_EVENT: WireFields = WireFields::new(&[], &[(6, &SUBSCRIPTION_RESCAN)]);
const OWNER_COMPLETE_THROUGH: WireFields = WireFields::new(&[7, 8, 9], &[(5, &CUT_CERTIFICATE)]);
const ROW_CHANGE_PAGE: WireFields = WireFields::new(&[13, 14, 15], &[(11, &CUT_CERTIFICATE), (12, &OWNER_COMPLETE_THROUGH)]);
const INTEREST_REFUSED: WireFields = WireFields::new(&[], &[(2, &REFUSAL)]);
const INTEREST_ENDED: WireFields = WireFields::new(&[], &[(2, &REFUSAL)]);
const WITNESS_INVALIDATED: WireFields = WireFields::new(&[3, 4], &[]).admitting(admit_reply!(data::WitnessInvalidated));
const AUTHORITY_REFUSED: WireFields = WireFields::new(&[], &[(2, &REFUSAL)]);
const AUTHORITY_ENDED: WireFields = WireFields::new(&[], &[(2, &REFUSAL)]);
const FAMILY_MEMBER_PAGE_REPLY: WireFields = WireFields::new(&[4, 9], &[]).admitting(admit_reply!(data::FamilyMemberPageReply));
const FAMILY_SCAN_RESULT: WireFields = WireFields::new(&[], &[(1, &FAMILY_MEMBER_PAGE_REPLY)]);
const FAMILY_SCAN_COMMAND: WireFields = WireFields::new(&[], &[(2, &FAMILY_SCAN_RESULT)]);
const READ_FOOTPRINT: WireFields = WireFields::new(&[9, 10], &[]);
const ANSWER_ROWS: WireFields = WireFields::new(&[], &[(4, &READ_FOOTPRINT)]);
const ANSWER_NEAREST: WireFields = WireFields::new(&[], &[(3, &READ_FOOTPRINT)]);
const ANSWER_FUSED_COMPONENT: WireFields = WireFields::new(&[], &[(1, &READ_FOOTPRINT)]);
const ANSWER_FUSED: WireFields = WireFields::new(&[], &[(3, &READ_FOOTPRINT), (4, &ANSWER_FUSED_COMPONENT)]);
const ANSWER_SECTION_PAGE: WireFields = WireFields::new(&[], &[(1, &ANSWER_ROWS)]);
const ANSWER: WireFields = WireFields::new(&[], &[(1, &ANSWER_ROWS), (4, &ANSWER_ROWS), (5, &ANSWER_NEAREST), (21, &ANSWER_FUSED), (23, &ANSWER_SECTION_PAGE), (22, &READ_FOOTPRINT)]);
const READ_PAGE: WireFields = WireFields::new(&[14, 15], &[(2, &ANSWER), (4, &READ_CUT_EVIDENCE)]);
const READ_REPLY: WireFields = WireFields::new(&[], &[(1, &READ_PAGE), (2, &REFUSAL)]);
const FAMILY_SCAN_FINISHED: WireFields = WireFields::new(&[], &[(1, &READ_REPLY)]);
const LOGICAL_CENSUS_ENTRY: WireFields = WireFields::new(&[], &[(3, &REFUSAL)]);
const LOGICAL_CENSUSES: WireFields = WireFields::new(&[], &[(1, &LOGICAL_CENSUS_ENTRY)]);
const RETAINED_FOOTPRINT_ENTRY: WireFields = WireFields::new(&[], &[(3, &REFUSAL)]);
const RETAINED_FOOTPRINTS: WireFields = WireFields::new(&[], &[(1, &RETAINED_FOOTPRINT_ENTRY)]);
const INDEXED_SEALED_CHANGES_PAGE: WireFields = WireFields::new(&[], &[(1, &ROW_CHANGE_PAGE)]);
const SEALED_CHANGES_REGISTRY_CHANGED: WireFields = WireFields::new(&[], &[(1, &INDEXED_SEALED_CHANGES_PAGE)]);
const SUBMIT_REPLY: WireFields = WireFields::new(&[], &[(3, &REFUSAL)]);

fn reply_fields<R: 'static>() -> Option<&'static WireFields> {
    let reply = TypeId::of::<R>();
    macro_rules! fields_for {
        ($($ty:path => $fields:expr,)*) => {
            $(if reply == TypeId::of::<$ty>() { return Some($fields); })*
        };
    }
    fields_for! {
        cell::ArmedDeadlinesReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        cell::AttachReply => &const { WireFields::new(&[], &[(1, &CREATED), (2, &REFUSAL)]) },
        cell::ServingScopeReply => &SERVING_SCOPE_REPLY,
        cell::ConfirmScopesReply => &const { WireFields::new(&[], &[(1, &SERVING_SCOPE_REPLY)]) },
        cell::CreateReply => &const { WireFields::new(&[], &[(1, &CREATED), (2, &REFUSAL)]) },
        cell::DropReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        cell::FeedPositionReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        cell::FiredDeadlinesReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        cell::ForkDiscardReply => &const { WireFields::new(&[], &[(1, &FORK_DISCARDED), (2, &REFUSAL)]) },
        cell::ForkFilterOpeningReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        cell::ForkReply => &const { WireFields::new(&[], &[(1, &FORKED), (2, &REFUSAL)]) },
        cell::GrantRootsReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        cell::HeadsReply => &const { WireFields::new(&[], &[(1, &HEADS_READ), (2, &REFUSAL)]) },
        cell::PoolEnvelopeReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        cell::PoolHeadReplayReply => &const { WireFields::new(&[], &[(1, &POOL_HEAD_REPLAY_PAGE), (2, &REFUSAL)]) },
        cell::PoolWatchReply => &POOL_WATCH_REPLY,
        cell::ReadSuspensionReply => &const { WireFields::new(&[], &[(2, &SUSPENSION_RECEIPT), (3, &REFUSAL)]) },
        cell::RestoreChainReply => &const { WireFields::new(&[], &[(1, &RESTORE_CHAIN_PAGE), (2, &REFUSAL)]) },
        cell::RestoreReply => &const { WireFields::new(&[], &[(1, &RESTORE_DONE), (2, &REFUSAL)]) },
        cell::ResumeReply => &const { WireFields::new(&[], &[(1, &RESUMPTION_RECEIPT), (2, &REFUSAL)]) },
        cell::RetirePoolReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        cell::RotateGrantRootReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        cell::RouteChangesReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        cell::RouteReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        cell::RouteSnapshotReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        cell::SealTerminalReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        cell::SealsAfterReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        cell::SuspendReply => &const { WireFields::new(&[], &[(1, &SUSPENSION_RECEIPT), (2, &REFUSAL)]) },
        cell::WatchSessionReply => &const { WireFields::new(&[], &[(4, &SUBSCRIPTION_EVENT), (5, &REFUSAL), (6, &POOL_WATCH_REPLY)]) },
        data::ChangesReply => &const { WireFields::new(&[], &[(1, &ROW_CHANGE_PAGE), (2, &REFUSAL), (5, &INTEREST_REFUSED), (8, &INTEREST_ENDED), (11, &WITNESS_INVALIDATED), (17, &AUTHORITY_REFUSED), (19, &AUTHORITY_ENDED)]) },
        data::EraseStatusReply => &const { WireFields::new(&[], &[(3, &REFUSAL)]) },
        data::FamilyMemberPageReply => &FAMILY_MEMBER_PAGE_REPLY,
        data::ReadReply => &READ_REPLY,
        data::FamilyScanStep => &const { WireFields::new(&[], &[(2, &FAMILY_SCAN_FINISHED)]) },
        data::HandoffReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        data::LogicalCensusReply => &const { WireFields::new(&[], &[(4, &LOGICAL_CENSUSES), (5, &REFUSAL)]) },
        data::OwnerCounterPage => &const { WireFields::new(&[4, 9], &[]).admitting(admit_reply!(data::OwnerCounterPage)) },
        data::PendingRowDuesReply => &const { WireFields::new(&[], &[(3, &REFUSAL)]) },
        data::PinFeedReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        data::PlaceCensusReply => &const { WireFields::new(&[6, 7], &[]).admitting(admit_reply!(data::PlaceCensusReply)) },
        data::RaiseFloorReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        data::ReadGlobalGenerationsReply => &const { WireFields::new(&[], &[(4, &READ_CUT_EVIDENCE)]) },
        data::ReleaseFeedPinReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        data::RestorableFloorsReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        data::RetainedFloorReply => &const { WireFields::new(&[], &[(2, &REFUSAL)]) },
        data::RetainedFootprintReply => &const { WireFields::new(&[], &[(1, &RETAINED_FOOTPRINTS), (2, &REFUSAL)]) },
        data::SealedChangesReply => &const { WireFields::new(&[], &[(1, &ROW_CHANGE_PAGE), (2, &REFUSAL), (4, &INDEXED_SEALED_CHANGES_PAGE), (5, &SEALED_CHANGES_REGISTRY_CHANGED)]) },
        data::SealedReadReply => &const { WireFields::new(&[], &[(1, &READ_PAGE), (2, &REFUSAL)]) },
        data::SubmitReply => &SUBMIT_REPLY,
    }
    None
}

#[derive(Clone, Copy)]
enum Check {
    RetiredFields,
    Reply(Option<&'static dyn CutVerifier>),
}

fn malformed_reply(error: prost::DecodeError) -> Status {
    Status::invalid_argument(error.to_string())
}

fn check(bytes: &[u8], schema: &WireFields, mode: Check) -> Result<(), Status> {
    let mut fields = bytes;
    while !fields.is_empty() {
        let (tag, wire) = decode_key(&mut fields).map_err(malformed_reply)?;
        if schema.retired.contains(&tag) {
            return Err(Status::invalid_argument("Evidence carries a retired custody field"));
        }
        let nested = schema.nested.iter().find(|(field, _)| *field == tag);
        if let (WireType::LengthDelimited, Some((_, nested))) = (wire, nested) {
            let length = usize::try_from(decode_varint(&mut fields).map_err(malformed_reply)?)
                .map_err(|_| Status::invalid_argument("Evidence message is too large"))?;
            let (body, rest) = fields.split_at_checked(length)
                .ok_or_else(|| Status::invalid_argument("Evidence message is truncated"))?;
            check(body, nested, mode)?;
            fields = rest;
        } else {
            skip_field(wire, tag, &mut fields, DecodeContext::default()).map_err(malformed_reply)?;
        }
    }
    if let (Check::Reply(verifier), Some(admit)) = (mode, schema.admit) {
        admit(bytes, verifier)?;
    }
    Ok(())
}

/// Decodes the wire shape for status relays. Client code uses `crate::status::decode_refusal`.
pub fn decode_refusal(bytes: &[u8]) -> Result<data::Refusal, Status> {
    check(bytes, &REFUSAL, Check::RetiredFields)?;
    data::Refusal::decode(bytes).map_err(malformed_reply)
}

pub fn check_family_scan_command(bytes: &[u8]) -> Result<(), Status> {
    check(bytes, &FAMILY_SCAN_COMMAND, Check::RetiredFields)
}

pub(crate) struct CheckedReplyCodec<W, R> {
    prost: ProstCodec<W, R>,
    verifier: Option<&'static dyn CutVerifier>,
}

impl<W, R> CheckedReplyCodec<W, R> {
    pub(crate) fn new(verifier: Option<&'static dyn CutVerifier>) -> Self {
        Self { prost: ProstCodec::new(), verifier }
    }
}

impl<W: Message + Send + 'static, R: Message + Default + Send + 'static> Codec for CheckedReplyCodec<W, R> {
    type Encode = W;
    type Decode = R;
    type Encoder = ProstEncoder<W>;
    type Decoder = CheckedReply<R>;

    fn encoder(&mut self) -> Self::Encoder { self.prost.encoder() }

    fn decoder(&mut self) -> Self::Decoder {
        CheckedReply { fields: reply_fields::<R>(), verifier: self.verifier, message: PhantomData }
    }
}

pub(crate) struct CheckedReply<R> {
    fields: Option<&'static WireFields>,
    verifier: Option<&'static dyn CutVerifier>,
    message: PhantomData<R>,
}

impl<R: Message + Default> Decoder for CheckedReply<R> {
    type Item = R;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> Result<Option<R>, Status> {
        let decoded = if let Some(fields) = self.fields {
            let bytes = frame.copy_to_bytes(frame.remaining());
            check(&bytes, fields, Check::Reply(self.verifier))?;
            R::decode(bytes)
        } else {
            R::decode(frame)
        };
        decoded.map(Some).map_err(malformed_reply)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{evidence::certificate::UNSUPPORTED_CUT_EXTENSION, status};
    use data::{edep_evidence::Observation, refusal::Reason};
    use prost::encoding::bytes::encode;

    fn check_reply<R: Message + 'static>(reply: R) -> Result<(), Status> {
        check(&reply.encode_to_vec(), reply_fields::<R>().unwrap(), Check::Reply(None))
    }

    fn assert_unsupported_cut(status: Status) {
        assert_eq!(status.code(), tonic::Code::Unimplemented);
        assert_eq!(
            status::decode_refusal(&status, None).unwrap().unwrap().reason,
            Some(Reason::Unsupported(data::refusal::Unsupported { feature: UNSUPPORTED_CUT_EXTENSION.name.to_owned() })),
        );
    }

    #[test]
    fn client_checks_dependency_evidence_before_yielding_pages_witnesses_or_refusals() {
        let placed = data::EdepEvidence {
            observation: Some(Observation::CriticalPlaced(data::PlacedEdepEvidence { version: Some(0) })),
        };
        let base = data::EdepEvidence { observation: Some(Observation::Base(0)) };
        let replies = |edep_evidence: Option<data::EdepEvidence>| {
            [
                check_reply(data::PlaceCensusReply { edep_evidence: edep_evidence.clone(), ..Default::default() }),
                check_reply(data::FamilyMemberPageReply { edep_evidence: edep_evidence.clone(), ..Default::default() }),
                check_reply(data::OwnerCounterPage { edep_evidence: edep_evidence.clone(), ..Default::default() }),
                check_reply(data::ChangesReply {
                    outcome: Some(data::changes_reply::Outcome::WitnessInvalidated(data::WitnessInvalidated {
                        edep_evidence: edep_evidence.clone(), ..Default::default()
                    })),
                    ..Default::default()
                }),
                check_reply(data::ReadReply {
                    outcome: Some(data::read_reply::Outcome::Refusal(data::Refusal {
                        edep_evidence, ..Default::default()
                    })),
                    ..Default::default()
                }),
            ]
        };
        for result in replies(None).into_iter().chain(replies(Some(base))) {
            result.unwrap();
        }
        for result in replies(Some(placed)) {
            assert_unsupported_cut(result.unwrap_err());
        }
    }

    #[test]
    fn registry_owner_evidence_is_admitted_even_when_the_refusal_has_no_top_level_observation() {
        let owner = |observation| data::refusal::RegistryOwnerEvidence {
            owner: 2, edep_evidence: Some(data::EdepEvidence { observation: Some(observation) }),
        };
        let mut refusal = data::Refusal::new(Reason::InvalidRequest(data::Empty {}), data::RefusalEffect::NotApplied);
        refusal.registry_owners.push(owner(Observation::Base(0)));
        assert_eq!(
            refusal.admitted_edep(None).unwrap_err().code,
            super::super::certificate::CERTIFICATE_INVALID,
        );
        refusal.registry_owners[0] = owner(Observation::CriticalPlaced(data::PlacedEdepEvidence { version: Some(0) }));
        assert_unsupported_cut(check_reply(data::ReadReply {
            outcome: Some(data::read_reply::Outcome::Refusal(refusal.clone())),
            ..Default::default()
        }).unwrap_err());
        let details = Status::with_details(tonic::Code::InvalidArgument, "Refused", refusal.encode_to_vec().into());
        assert_unsupported_cut(status::decode_refusal(&details, None).unwrap_err());
    }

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
        assert!(check(&reply, reply_fields::<data::ReadReply>().unwrap(), Check::Reply(None)).is_err());
        let mut registry_owner = Vec::new();
        encode(3, &Vec::new(), &mut registry_owner);
        let mut refusal = Vec::new();
        encode(135, &registry_owner, &mut refusal);
        assert!(decode_refusal(&refusal).is_err());
    }
}
