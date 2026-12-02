use std::sync::Arc;

use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_fold::{
    codec::Decoded,
    history::{Delivery, Machine},
    install::{self, Candidate, Evidence, ImageHeader, InstallError, Refusal, ReplayCursor},
    kafka::TermFence,
    select::{AnnouncePosition, bases},
};
use rtdb_format::envelope::chained::ChainedReplicaFrame;
use rtdb_storage::log::StoredLogRecord;
use rtdb_types::{
    Anomaly, Result,
    kernel::{Announce, Digest, Entry, Pos},
};
use sha2::{Digest as _, Sha256};

use super::{
    external_checkpoint::ExternalResumes,
    kafka_fold::{KafkaFold, KafkaOrigin, KafkaReplayAnchor, next_effective},
    replay_frame::{KafkaReplay, KafkaReplayFrame},
};

pub(super) enum RecoveryError<M: Machine> {
    Fault(Anomaly),
    Refused(Refusal),
    Install(InstallError<M::Retry, M::Invalid>),
}

pub(super) fn kafka_image_root(
    image_root: Digest,
    anchor: KafkaReplayAnchor,
    external: &[u8],
) -> Digest {
    let mut hash = Sha256::new();
    if external.is_empty() {
        hash.update(b"rtdb.kafka.checkpoint.v1");
    } else {
        hash.update(b"rtdb.kafka.checkpoint.v2");
    }
    hash.update(image_root);
    hash.update(anchor.encode());
    hash.update(external);
    hash.finalize().into()
}

pub(super) struct KafkaRestart<M: Machine> {
    evidence: Evidence,
    announcement_at: Pos,
    announcement: Announce,
    codec: u64,
    image: Decoded<M>,
    cursor: ReplayCursor,
    fence: TermFence,
    effective: Pos,
    origin: KafkaOrigin,
    suffix: Vec<Delivery<M::Value>>,
    reservations: Vec<Arc<MemoryReservation>>,
    external_resumes: ExternalResumes,
}

impl<M: Machine> KafkaRestart<M> {
    pub(super) fn open(
        evidence: Evidence,
        announcement_at: Pos,
        announcement: Announce,
        codec: u64,
        mut image: Decoded<M>,
        anchor: KafkaReplayAnchor,
        external_checkpoint: &[u8],
    ) -> std::result::Result<Self, RecoveryError<M>> {
        let position = AnnouncePosition {
            at: announcement_at.0,
            through: announcement.through.0,
        };
        if bases(evidence.floor, evidence.head, &[position]).is_empty() {
            return Err(RecoveryError::Refused(Refusal::Unannounced));
        }
        image.root = kafka_image_root(image.root, anchor, external_checkpoint);
        let header = announced(&evidence, &announcement);
        let cursor = install::replay_cursor(evidence, announcement_at.0, &header, codec, &image)
            .map_err(RecoveryError::Refused)?;
        let fence = anchor
            .reopen(cursor.cursor())
            .map_err(RecoveryError::Fault)?;
        let external_resumes = ExternalResumes::restore(external_checkpoint, &image.intake)
            .map_err(RecoveryError::Fault)?;
        Ok(Self {
            evidence,
            announcement_at,
            announcement,
            codec,
            image,
            cursor,
            fence,
            effective: anchor.effective,
            origin: anchor.origin,
            suffix: Vec::new(),
            reservations: Vec::new(),
            external_resumes,
        })
    }

    pub(super) fn push(
        &mut self,
        record: &StoredLogRecord,
        memory: &Arc<MemoryBudget>,
        project: impl FnOnce(ChainedReplicaFrame) -> Result<Entry<M::Value>>,
    ) -> std::result::Result<(), RecoveryError<M>> {
        let bound = crate::logs::replica_decode_bound(record.record.payload.len())
            .map_err(RecoveryError::Fault)?;
        let reservation = memory.reserve(bound).map_err(RecoveryError::Fault)?;
        let frame = KafkaReplayFrame::decode(record).map_err(RecoveryError::Fault)?;
        let staged = frame
            .stage(self.cursor.cursor(), &self.fence, project)
            .map_err(RecoveryError::Fault)?;
        let KafkaReplay::Advance {
            delivery,
            fence,
            resume,
        } = staged
        else {
            return Err(RecoveryError::Refused(Refusal::InexactSuffix));
        };
        let effective = next_effective(self.effective, delivery.entry().is_some())
            .map_err(RecoveryError::Fault)?;
        self.cursor
            .advance(&delivery)
            .map_err(RecoveryError::Refused)?;
        self.effective = effective;
        self.fence = fence;
        if let Some(resume) = resume {
            self.external_resumes.observe(resume);
        }
        self.suffix.push(delivery);
        self.reservations.push(reservation);
        Ok(())
    }

    pub(super) fn install(self) -> std::result::Result<KafkaFold<M>, RecoveryError<M>> {
        let target_chain = self.cursor.cursor().chain();
        let anchor = KafkaReplayAnchor::capture(
            self.cursor.cursor(),
            &self.fence,
            self.effective,
            self.origin,
        );
        let verified = install::verify_cut(
            Candidate {
                evidence: Some(self.evidence),
                announce_at: self.announcement_at.0,
                announced: announced(&self.evidence, &self.announcement),
                current_codec: self.codec,
                target: self.evidence.head,
                target_chain,
                suffix: self.suffix,
            },
            self.image,
        )
        .map_err(RecoveryError::Refused)?;
        let installed = install::install(verified).map_err(RecoveryError::Install)?;
        KafkaFold::restore(installed, anchor, self.external_resumes).map_err(RecoveryError::Fault)
    }
}

fn announced<'a>(evidence: &Evidence, announce: &'a Announce) -> ImageHeader<'a> {
    ImageHeader {
        incarnation: evidence.incarnation,
        through: announce.through.0,
        chain: announce.chain,
        root: announce.root,
        codec: announce.codec,
        keys: &announce.keys,
        fold: announce.fold,
    }
}
