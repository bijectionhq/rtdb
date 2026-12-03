use std::{future::Future, sync::Arc, time::Duration};

use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_fold::{
    codec::Decoded,
    history::{Delivery, Machine},
    install::{self, Candidate, Evidence, ImageHeader, InstallError, Refusal, ReplayCursor},
    kafka::TermFence,
    select::{AnnouncePosition, bases},
};
use rtdb_format::envelope::chained::{ChainedBody, ChainedReplicaFrame};
use rtdb_storage::log::StoredLogRecord;
use rtdb_types::{
    Anomaly, Result,
    kernel::{Announce, Digest, Entry, Pos},
};
use sha2::{Digest as _, Sha256};

use crate::PartitionLogs;

use super::{
    external_checkpoint::ExternalResumes,
    kafka_fold::{KafkaFold, KafkaOrigin, KafkaReplayAnchor, next_effective},
    replay_frame::{KafkaFrame, KafkaReplay, KafkaReplayFrame},
};

pub(super) struct AnnouncedCut {
    pub at: Pos,
    pub announcement: Announce,
    _reservation: Arc<MemoryReservation>,
}

enum AnnouncementRecord {
    Barrier,
    Hint(Option<Pos>),
    Announced(AnnouncedCut),
}

/// Looks up an in-band candidate. `KafkaRestart::install` certifies its membership through replay.
pub(super) async fn read_announcement(
    logs: &PartitionLogs,
    evidence: Evidence,
    timeout: Duration,
) -> Result<Option<AnnouncedCut>> {
    find_announcement(evidence, logs.memory(), |at| {
        logs.read_kafka_replica_at(at, timeout)
    })
    .await
}

async fn find_announcement<Read>(
    evidence: Evidence,
    memory: &Arc<MemoryBudget>,
    mut fetch: impl FnMut(Pos) -> Read,
) -> Result<Option<AnnouncedCut>>
where
    Read: Future<Output = Result<StoredLogRecord>>,
{
    if evidence.floor == 0 {
        return Ok(None);
    }
    let retained = evidence.floor..=evidence.head;
    let mut try_hint = true;
    for coordinate in retained.clone().rev() {
        let at = Pos(coordinate);
        match classify_announcement(evidence, at, fetch(at).await?, memory)? {
            AnnouncementRecord::Announced(announcement) => return Ok(Some(announcement)),
            // The head may be a losing writer's entry. A hint still needs the in-band record.
            AnnouncementRecord::Hint(Some(pointed))
                if std::mem::take(&mut try_hint)
                    && retained.contains(&pointed.0)
                    && pointed < at =>
            {
                if let AnnouncementRecord::Announced(announcement) =
                    classify_announcement(evidence, pointed, fetch(pointed).await?, memory)?
                {
                    return Ok(Some(announcement));
                }
            }
            AnnouncementRecord::Hint(None) => try_hint = false,
            AnnouncementRecord::Hint(_) | AnnouncementRecord::Barrier => {}
        }
    }
    Ok(None)
}

fn classify_announcement(
    evidence: Evidence,
    at: Pos,
    record: StoredLogRecord,
    memory: &Arc<MemoryBudget>,
) -> Result<AnnouncementRecord> {
    let bound = crate::logs::replica_decode_bound(record.record.payload.len())?;
    let reservation = memory.reserve(bound)?;
    let frame = KafkaReplayFrame::decode(&record)?;
    if frame.at != at {
        return Err(invalid_announcement());
    }
    Ok(match frame.frame {
        KafkaFrame::Barrier(_) => AnnouncementRecord::Barrier,
        KafkaFrame::Entry(ChainedReplicaFrame {
            body: ChainedBody::Announce(announcement),
            ..
        }) if is_candidate(evidence, at, &announcement) => {
            AnnouncementRecord::Announced(AnnouncedCut {
                at,
                announcement,
                _reservation: reservation,
            })
        }
        KafkaFrame::Entry(entry) => AnnouncementRecord::Hint(entry.header.replay_from),
    })
}

fn is_candidate(evidence: Evidence, at: Pos, announcement: &Announce) -> bool {
    let position = AnnouncePosition {
        at: at.0,
        through: announcement.through.0,
    };
    !bases(evidence.floor, evidence.head, &[position]).is_empty()
}

fn invalid_announcement() -> Anomaly {
    Anomaly::fault(
        "rtdb/journal-regressed",
        "Kafka returned a different position during announcement discovery",
    )
}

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
        if !is_candidate(evidence, announcement_at, &announcement) {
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

#[cfg(test)]
mod tests {
    use std::future::ready;

    use bytes::Bytes;
    use rtdb_fold::{digest::stored_frame_digest, install::EvidenceKind};
    use rtdb_format::envelope::{ReplicaBody, barrier::Barrier};
    use rtdb_storage::log::{LogMetadata, LogOffset, LogRecord};
    use rtdb_types::{
        Term, TermSequence, Timestamp,
        kernel::{Header, Incarnation},
    };

    use super::*;

    fn stored(at: u64, bytes: Bytes) -> StoredLogRecord {
        let digest = stored_frame_digest(&bytes);
        let metadata = LogMetadata {
            offset: LogOffset(i64::try_from(at).unwrap() - 1),
            timestamp: Timestamp(10),
        };
        StoredLogRecord {
            record: LogRecord::new(metadata, bytes),
            digest,
            authenticated: None,
        }
    }

    fn message(at: u64, body: ChainedBody, replay_from: Option<Pos>) -> StoredLogRecord {
        let bytes = ChainedReplicaFrame {
            header: Header {
                prev: [7; 32],
                replay_from,
            },
            term: Term(2),
            sequence: TermSequence(1),
            body,
        }
        .encode()
        .unwrap();
        stored(at, bytes.into())
    }

    fn announce() -> Announce {
        Announce {
            through: Pos(2),
            root: [1; 32],
            codec: 1,
            keys: vec![],
            chain: [2; 32],
            fold: [3; 32],
            t_through: Timestamp(10),
        }
    }

    #[tokio::test]
    async fn recovery_announcement_follows_the_retained_pointer_past_barriers() {
        let mut requested = Vec::new();
        let evidence = Evidence {
            kind: EvidenceKind::Restart,
            incarnation: Incarnation([5; 32]),
            floor: 3,
            head: 8,
        };
        let memory = MemoryBudget::new(1 << 20);
        let announced = find_announcement(evidence, &memory, |at| {
            requested.push(at);
            let record = match at.0 {
                8 => stored(
                    8,
                    Bytes::copy_from_slice(&Barrier::new(Term(2), [4; 16]).unwrap().encode()),
                ),
                7 => message(
                    7,
                    ChainedBody::Replica(ReplicaBody::NoOp(Default::default())),
                    Some(Pos(3)),
                ),
                3 => message(3, ChainedBody::Announce(announce()), None),
                _ => panic!("the replay pointer must jump to the announcement"),
            };
            ready(Ok(record))
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(requested, [Pos(8), Pos(7), Pos(3)]);
        assert_eq!(announced.at, Pos(3));
        assert_eq!(announced.announcement, announce());
        assert!(memory.used_bytes() > 0);
        drop(announced);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn recovery_announcement_scans_the_retained_log_after_an_invalid_hint() {
        let evidence = Evidence {
            kind: EvidenceKind::Restart,
            incarnation: Incarnation([5; 32]),
            floor: 3,
            head: 8,
        };
        let memory = MemoryBudget::new(1 << 20);
        for pointed in [Pos(2), Pos(3), Pos(9)] {
            let announced = find_announcement(evidence, &memory, |at| {
                let record = match at.0 {
                    7 => message(7, ChainedBody::Announce(announce()), None),
                    8 | 3 => message(
                        at.0,
                        ChainedBody::Replica(ReplicaBody::NoOp(Default::default())),
                        Some(pointed),
                    ),
                    _ => panic!("the retained announcement must end candidate discovery"),
                };
                ready(Ok(record))
            })
            .await
            .unwrap()
            .unwrap();
            assert_eq!(announced.at, Pos(7));
            assert_eq!(announced.announcement, announce());
        }
    }

    #[tokio::test]
    async fn recovery_announcement_scans_the_first_retained_record_after_an_unusable_announcement()
    {
        let mut requested = Vec::new();
        let evidence = Evidence {
            kind: EvidenceKind::Restart,
            incarnation: Incarnation([5; 32]),
            floor: 3,
            head: 5,
        };
        let memory = MemoryBudget::new(1 << 20);
        let announced = find_announcement(evidence, &memory, |at| {
            requested.push(at);
            let record = match at.0 {
                5 => message(
                    at.0,
                    ChainedBody::Announce(Announce {
                        through: Pos(1),
                        ..announce()
                    }),
                    None,
                ),
                4 => message(
                    at.0,
                    ChainedBody::Replica(ReplicaBody::NoOp(Default::default())),
                    None,
                ),
                3 => message(at.0, ChainedBody::Announce(announce()), None),
                _ => panic!("candidate discovery must stay in the retained log"),
            };
            ready(Ok(record))
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(requested, [Pos(5), Pos(4), Pos(3)]);
        assert_eq!(announced.at, Pos(3));
        assert_eq!(announced.announcement, announce());
    }
}
