//! The log of one database on in-process keepers, for tests that show evidence of packets that a log committed.

use bytes::Bytes;
use rtdb_cell::test_support::{cell_logs::CellLogs, keepers::CellKeepers};
use rtdb_domain::placement::Scope;
use rtdb_frame_evidence::frame_header::{
    ContinuingHeader, ContinuingTime, DecisionKind, FrameCoordinates, FrameHeader, FrameOpening, HeaderCommitment, LocalHeader,
    LocalPlace, RestoredControlFields, RestoredRecordOpening, hiding_digest, record_leaf, restore_open_salt,
};
use rtdb_frame_evidence::{SegmentId, stored_frame::StoredFrame};
use rtdb_history::lineage::{Audience, AudienceSalt, Birth, BirthStatement, BirthTerms};
use rtdb_log::{AppendBatch, AppendOutcome, CommittedPacket, Frame, RtdbLog, Writer};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn, Version, WriterEpoch};
use rtdb_value::timestamp::Timestamp;

use crate::protocol::proto;
use super::{ExactFrame, exact_frame, sealed_restore, verify_frame};

/// What the root digests that a [`PacketWriter::first`] is born on.
pub const ROOT: [u8; 32] = [0x2a; 32];

/// The keepers of the cell of `scope`. Every keeper and every writer here has its identity from one authority, so the keepers
/// of one log certify the evidence of another.
pub fn keepers(scope: &Scope) -> CellKeepers { CellKeepers::new(scope, 3_600_000_000, rtdb_effects::system::effects()) }

/// What every birth here signs.
pub fn terms() -> BirthTerms {
    BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32]))
}

/// A writer of one database. Each append is one packet.
pub struct PacketWriter {
    database: DatabaseId,
    pub writer: Writer,
    /// The epoch at which it opened.
    pub epoch: WriterEpoch,
    /// The versions of the log over its positions.
    pub line: FrameCoordinates,
    /// The last record of the log.
    pub last: Lsn,
}

impl PacketWriter {
    /// The next writer of `database` on `log`, which takes the log over at its last record.
    pub async fn open(log: &dyn RtdbLog, database: DatabaseId, line: FrameCoordinates) -> Self {
        let writer = log.open_writer(database).await.unwrap();
        let last = log.tip(database).await.unwrap();
        let epoch = writer.generation().epoch();
        Self { database, writer, epoch, line, last }
    }

    /// The first writer of `database`, on keepers of its own. The log has no record yet.
    pub async fn first(database: DatabaseId, line: FrameCoordinates) -> Self {
        Self::first_in(&CellLogs::scope(), database, line).await
    }

    /// [`Self::first`] in the cell of `scope`.
    pub async fn first_in(scope: &Scope, database: DatabaseId, line: FrameCoordinates) -> Self {
        let log = keepers(scope).log(1, scope);
        log.birth(database, ROOT).await.unwrap();
        Self::open(log.as_ref(), database, line).await
    }

    /// [`Self::first`] of a database that was created empty, with the packet of its birth.
    pub async fn created(database: DatabaseId, line: FrameCoordinates) -> (Self, CommittedPacket) {
        let mut log = Self::first(database, line).await;
        let birth = log.birth(Birth::Created { database, writer_epoch: log.epoch, terms: terms() }).await;
        (log, birth)
    }

    fn opening(
        &self, plaintext: &[u8], salt: [u8; 32], header: impl FnOnce(SegmentId, [u8; 32]) -> FrameHeader,
    ) -> FrameOpening {
        let header = header(self.writer.generation().segment(), hiding_digest(&salt, plaintext));
        FrameOpening { header, record_leaf: record_leaf(&salt, plaintext) }
    }

    async fn append(&mut self, openings: Vec<FrameOpening>) -> CommittedPacket {
        let first = self.last.next().unwrap();
        let frames = (first.0..).map(Lsn).zip(openings).map(|(at, opening)| {
            let version = opening.header.coordinates().unwrap().version(at).unwrap();
            let body = StoredFrame { opening, ciphertext: Bytes::from_static(b"fixture ciphertext") }.encode().unwrap();
            Frame { cut: Cut::new(self.database.0, version.0), epoch: self.epoch, body }
        }).collect::<Vec<_>>();
        let append = match self.writer.append_payloads(AppendBatch::new(first, &frames).unwrap()).await {
            AppendOutcome::Committed(append) => append,
            other => panic!("the packet at {first:?} commits: {other:?}"),
        };
        let packet = CommittedPacket::acknowledged(&append, frames).unwrap();
        self.last = packet.last();
        packet
    }

    /// Appends the record of `birth`, wherever the log ends.
    pub async fn birth(&mut self, birth: Birth) -> CommittedPacket {
        let coordinates = self.line;
        let opening = self.opening(b"birth", [6; 32], |segment, digest| FrameHeader::Genesis { segment, birth, coordinates, digest });
        self.append(vec![opening]).await
    }

    fn transaction(&self, plaintext: &[u8], salt: [u8; 32], micros: i64, decision: Option<[u8; 32]>) -> FrameOpening {
        self.opening(plaintext, salt, |segment, digest| FrameHeader::Continuing(ContinuingHeader {
            segment, idle_rounds: Vec::new(), time: ContinuingTime::Committed(Timestamp(micros)), coordinates: self.line, digest,
            commitment: decision.map(HeaderCommitment::Decision),
        }))
    }

    /// Commits a transaction at `micros`.
    pub async fn commit(&mut self, micros: i64) -> CommittedPacket {
        self.commit_record(micros, [6; 32], b"transaction").await
    }

    /// Commits a transaction at `micros` whose record is `plaintext` under `salt`.
    pub async fn commit_record(&mut self, micros: i64, salt: [u8; 32], plaintext: &[u8]) -> CommittedPacket {
        let opening = self.transaction(plaintext, salt, micros, None);
        self.append(vec![opening]).await
    }

    /// Commits a decision of an embedded database, `ordinal` decisions after the one that made `version`.
    pub async fn commit_local(&mut self, version: Version, kind: DecisionKind, ordinal: u32) -> CommittedPacket {
        let at = self.last.next().unwrap();
        let opening = self.opening(b"decision", [6; 32], |segment, digest| {
            FrameHeader::Local(LocalHeader::new(segment, at, version, ordinal, LocalPlace::Decision(kind), digest).unwrap())
        });
        self.append(vec![opening]).await
    }

    /// Commits transactions up to the position `through` in one packet. Each has the time that its version numbers, and commits
    /// to `decision`.
    pub async fn commit_group(&mut self, through: u64, decision: Option<[u8; 32]>) -> CommittedPacket {
        let openings = (self.last.0 + 1..=through).map(Lsn).map(|at| {
            let version = self.line.version(at).unwrap();
            self.transaction(&at.0.to_be_bytes(), [6; 32], i64::try_from(version.0).unwrap(), decision)
        }).collect();
        self.append(openings).await
    }

    /// Commits the frame of a restore at the marker of `fields`.
    pub async fn restore(
        &mut self, fields: RestoredControlFields, salt: [u8; 32], plaintext: &[u8],
    ) -> (CommittedPacket, RestoredRecordOpening) {
        assert_eq!(self.last.next(), Some(fields.marker_position));
        let restored = RestoredRecordOpening { fields, salt: restore_open_salt(&salt) };
        let commitment = Some(HeaderCommitment::Restore(restored.digest().unwrap()));
        let coordinates = FrameCoordinates::aligned_at(fields.marker_position, fields.marker_version).unwrap();
        let opening = self.opening(plaintext, salt, |segment, digest| FrameHeader::Continuing(ContinuingHeader {
            segment, idle_rounds: Vec::new(), time: ContinuingTime::Untimed, coordinates, digest, commitment,
        }));
        (self.append(vec![opening]).await, restored)
    }
}

/// A frame as a reply shows it.
pub type Shown = (proto::SealEvidence, proto::FrameEvidence);

/// The frame at `at` of `packet`.
pub fn shown(packet: &CommittedPacket, at: u64) -> Shown {
    let ExactFrame { sealed, frame, .. } = exact_frame(packet, Lsn(at)).unwrap();
    (sealed, frame)
}

/// The digest that names the record of a frame.
pub fn digest(sealed: &proto::SealEvidence, frame: &proto::FrameEvidence) -> Bytes {
    Bytes::copy_from_slice(&verify_frame(sealed, frame).unwrap().opening.opening().header.digest())
}

/// `sealed` as a seal that says only that it covers a cut.
pub fn covering(sealed: &proto::SealEvidence) -> proto::SealEvidence {
    proto::SealEvidence { kind: proto::SealKind::Covering.into(), ..sealed.clone() }
}

/// The restore of `fields` as the only one in a log of `database`.
pub async fn restored(database: DatabaseId, fields: RestoredControlFields, salt: [u8; 32]) -> proto::SealedRestore {
    let (mut log, _) = PacketWriter::created(database, FrameCoordinates::default()).await;
    let before = fields.marker_position.0 - 1;
    if log.last < Lsn(before) { log.commit_group(before, None).await; }
    let (packet, opening) = log.restore(fields, salt, b"restore").await;
    sealed_restore(&Bytes::copy_from_slice(&database.0), &packet, &opening).unwrap()
}
