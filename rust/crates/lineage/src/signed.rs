use rtdb_stream_journal::{AuthenticatedCut, Epoch, HistoryInclusion, JournalTrustAnchor, Lsn, StreamId, text};
use rtdb_types::Result;
use sha2::{Digest, Sha256};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use uuid::Uuid;

use super::{ACTIVATION_RECORD_VERSION, Binding, ControlStream, Hash, PublicationProof, Settlement, SettlementCut, invalid, validate_deployment_name};

#[derive(Clone, Copy, Debug)]
pub struct ApplicationStream<'a> {
    pub stream: StreamId,
    pub anchor: &'a JournalTrustAnchor,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SignedApplicationCut {
    pub journal: Uuid,
    #[serde(with = "stream_hex")]
    pub stream: StreamId,
    pub through: Lsn,
    #[serde(with = "digest_hex")]
    pub root: Hash,
}

/// An application prefix closed by an administrative seal, with no writer
/// lease installed at the sealing epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HandoffFence {
    pub cut: SignedApplicationCut,
    pub epoch: Epoch,
}

impl SignedApplicationCut {
    pub fn verify(cut: &AuthenticatedCut, application: ApplicationStream<'_>) -> Result<Self> {
        cut.verify(application.anchor).map_err(|_| invalid("The application cut did not verify"))?;
        let metadata = Self::metadata(cut);
        if !metadata.matches(application) {
            return Err(invalid("The cut belongs to another application stream"));
        }
        Ok(metadata)
    }

    fn metadata(cut: &AuthenticatedCut) -> Self {
        Self { journal: cut.journal().0, stream: cut.stream(), through: cut.end(), root: cut.root() }
    }

    pub fn valid(self) -> bool {
        !self.journal.is_nil() && self.stream.0 != 0 && self.through.0 != 0 && self.root != [0; 32]
    }

    fn matches(self, application: ApplicationStream<'_>) -> bool {
        self.journal == application.anchor.journal().0
            && self.stream == application.stream
            && self.valid()
    }
}

/// The destination journal coordinate that commits an installed recovery.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SignedInstallationAnchor {
    pub journal: Uuid,
    #[serde(with = "stream_hex")]
    pub stream: StreamId,
    pub position: Lsn,
}

impl SignedInstallationAnchor {
    pub fn valid(self) -> bool {
        !self.journal.is_nil() && self.stream.0 != 0 && self.position.0 != 0
    }

    pub fn is_in(self, cut: SignedApplicationCut) -> bool {
        self.journal == cut.journal && self.stream == cut.stream && self.position <= cut.through
    }
}

/// The signed application prefix selected by an activation publication.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SignedLineageSegment {
    pub authority: Uuid,
    pub database: String,
    pub predecessor: Binding,
    pub successor: Binding,
    pub source: SignedApplicationCut,
    pub previous: Option<Hash>,
}

impl SignedLineageSegment {
    pub fn valid(&self) -> bool {
        !self.authority.is_nil()
            && validate_deployment_name(&self.database).is_ok()
            && valid_successor(self.predecessor, self.successor)
            && self.source.valid()
            && self.previous.is_none_or(|digest| digest != [0; 32])
    }

    pub fn digest(&self) -> Hash {
        let mut digest = Sha256::new();
        digest.update(b"rtdb.lineage-segment/v2\0");
        digest.update(serde_json::to_vec(self).expect("a lineage segment encodes as JSON"));
        digest.finalize().into()
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SignedLineageFloor {
    pub authority: Uuid,
    pub database: String,
    pub binding: Binding,
    pub source: SignedApplicationCut,
}

// The control inclusion authenticates the rest of the activation record too.
#[derive(Deserialize)]
struct ActivationRecord {
    version: u8,
    binding: Binding,
    publication: Option<serde_json::Value>,
    signed_floor: Option<SignedLineageFloor>,
}

#[derive(Deserialize)]
struct Publication {
    predecessor: Binding,
    signed_segment: SignedLineageSegment,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SignedAuthorization {
    pub journal: Uuid,
    #[serde(with = "stream_hex")]
    pub stream: StreamId,
    pub writer_epoch: Epoch,
    pub at: Lsn,
    pub payload_sha256: Hash,
    pub timing: AuthorizedTiming,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorizedTiming {
    pub exclusive_cutoff_micros: i64,
    pub receiver_certificate_sha256: Hash,
}

#[allow(clippy::too_many_arguments)]
pub fn verify_signed_settlement(
    authority: Uuid,
    database: &str,
    control: ControlStream<'_>,
    application: ApplicationStream<'_>,
    expected: Binding,
    authorization: SignedAuthorization,
    publication: Option<&PublicationProof>,
    inclusion: Option<&HistoryInclusion>,
    selected: Option<SettlementCut>,
) -> Result<Settlement> {
    validate_deployment_name(database)?;
    if authority.is_nil()
        || control.stream.0 == 0
        || !control.anchor.independent_of(application.anchor)
        || expected.incarnation.is_nil()
        || expected.revision == 0
        || authorization.journal != application.anchor.journal().0
        || authorization.stream != application.stream
        || authorization.stream.0 == 0
        || authorization.writer_epoch.0 == 0
        || authorization.at.0 == 0
        || authorization.timing.exclusive_cutoff_micros <= 0
        || authorization.timing.receiver_certificate_sha256 == [0; 32]
    {
        return Err(invalid("Invalid independent journal bindings or signed authorization"));
    }
    if selected.is_some_and(|cut| cut.predecessor != expected
        || !valid_successor(cut.predecessor, cut.successor) || cut.end.0 == 0)
    {
        return Err(invalid("Invalid selected successor cut"));
    }
    let Some(publication) = publication else {
        return Ok(Settlement::Pending);
    };
    let bytes = publication.checked_record(authority, database, control)?;
    let record: ActivationRecord = serde_json::from_slice(bytes)
        .map_err(|_| invalid("The control record does not carry signed application lineage"))?;
    if record.version != ACTIVATION_RECORD_VERSION {
        return Err(invalid("The control record is not a supported activation record"));
    }

    let (source, closed) = if selected.is_none() {
        let floor = record.signed_floor.ok_or_else(|| invalid("The control record publishes no signed application floor"))?;
        if floor.authority != authority || floor.database != database
            || floor.binding != expected || floor.binding != record.binding
        {
            return Err(invalid("The publication is not the expected lineage floor"));
        }
        (floor.source, false)
    } else {
        let publication: Publication = serde_json::from_value(record.publication.ok_or_else(|| invalid("The control record publishes no application lineage"))?)
            .map_err(|_| invalid("The control record does not carry a signed application segment"))?;
        let segment = publication.signed_segment;
        if !segment.valid() || segment.authority != authority || segment.database != database
            || segment.predecessor != publication.predecessor || segment.successor != record.binding
            || selected.is_some_and(|cut| {
                cut.predecessor != segment.predecessor || cut.successor != segment.successor || cut.end != segment.source.through
            })
        {
            return Err(invalid("The publication differs from the selected lineage segment"));
        }
        (segment.source, true)
    };
    if !source.matches(application) {
        return Err(invalid("The lineage cut covers another application journal or stream"));
    }
    if source.through < authorization.at {
        return Ok(if closed { Settlement::Release } else { Settlement::Pending });
    }
    let Some(inclusion) = inclusion else {
        return Ok(Settlement::Pending);
    };
    let verified = inclusion.verify(application.anchor)
        .map_err(|_| invalid("The application history inclusion did not verify"))?;
    if SignedApplicationCut::metadata(&inclusion.cut()) != source || verified.at != authorization.at {
        return Err(invalid("The application inclusion opens another published cut or position"));
    }
    if verified.writer_epoch != authorization.writer_epoch || verified.payload_sha256 != authorization.payload_sha256 {
        return Ok(Settlement::Release);
    }
    let Some(timing) = verified.timing else {
        return Ok(Settlement::Pending);
    };
    if timing.exclusive_cutoff_micros != authorization.timing.exclusive_cutoff_micros
        || timing.receiver_certificate_sha256 != authorization.timing.receiver_certificate_sha256
        || timing.quorum_sync_upper_micros >= timing.exclusive_cutoff_micros
        || timing.evidence_sha256 == [0; 32]
    {
        return Err(invalid("The authorized append has conflicting or invalid timing evidence"));
    }
    Ok(Settlement::Capture)
}

fn valid_successor(predecessor: Binding, successor: Binding) -> bool {
    !predecessor.incarnation.is_nil() && !successor.incarnation.is_nil()
        && predecessor.incarnation != successor.incarnation && predecessor.revision != 0
        && predecessor.revision.checked_add(1) == Some(successor.revision)
}

mod stream_hex {
    use super::*;

    pub(super) fn serialize<S: Serializer>(stream: &StreamId, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&text::stream_to_text(*stream))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> std::result::Result<StreamId, D::Error> {
        let value = String::deserialize(deserializer)?;
        text::stream_from_text(&value).ok_or_else(|| de::Error::custom("expected a 32-digit lowercase hexadecimal stream ID"))
    }
}

mod digest_hex {
    use super::*;

    pub(super) fn serialize<S: Serializer>(digest: &Hash, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let encoded: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
        serializer.serialize_str(&encoded)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Hash, D::Error> {
        let text = String::deserialize(deserializer)?;
        let invalid = || de::Error::custom("expected a 64-digit lowercase hexadecimal digest");
        if text.len() != 64 || !text.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)) {
            return Err(invalid());
        }
        let mut output = [0; 32];
        for (index, byte) in output.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).map_err(|_| invalid())?;
        }
        Ok(output)
    }
}
