//! The receipts of the parked ends of a database, and the packets that they prove.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_step;

use futures::TryStreamExt as _;
use rtdb_cell_registers::records::ParkedSeal;
use rtdb_cell_registers::standing::EvidenceDigest;
use rtdb_log::{CommittedPacket, Frame, StorageRefusal, VerifiedAppend, errors::EVIDENCE_MISSING};

use super::*;
use super::parking::is_of_end;

/// The record at the end of a parked log, as a suspension states it.
#[derive(Clone, Copy)]
pub(super) struct EndRecord {
    pub(super) version: Version,
    pub(super) time_micros: Option<i64>,
    /// What the header of the frame there hides its record under. No frame holds position zero.
    pub(super) frame_digest: Option<[u8; 32]>,
}

impl EndRecord {
    /// This record as the cut of a suspension that the standing takes at `successor`.
    pub(super) fn cut(self, at: Lsn, successor: u64) -> SuspensionCut {
        let Self { version, time_micros, frame_digest } = self;
        ParkedCut { head_position: at.0, head_version: successor, time_micros, frame_digest }.suspended_at(version)
    }
}

impl Seats {
    fn history(&self) -> crate::seal_history::StoredSealHistory {
        let opener = self.databases.opener();
        crate::seal_history::StoredSealHistory::new(Arc::clone(opener.store()), opener.domain_name().to_owned())
    }

    /// The packet of `db` that `seal` proves, up to its last record `at`, rebuilt from the records of the log.
    async fn proven_packet(&self, db: Db, seal: &KeptSeal, at: Lsn) -> Result<CommittedPacket> {
        seal.opened(self.own.log.as_ref(), db, at)?;
        let records = self.own.log.read(DatabaseId::from(db.0), seal.first(), at).map_err(StorageRefusal::anomaly)?;
        let frames = records.map_ok(|(_, frame)| frame).try_collect().await.map_err(StorageRefusal::anomaly)?;
        let packet = CommittedPacket::new(seal.first(), frames, seal.proof().clone()).map_err(StorageRefusal::anomaly)?;
        packet.verify(self.own.log.as_ref()).map_err(StorageRefusal::anomaly)?;
        Ok(packet)
    }

    /// The committed packet of `db` that ends at `at`, whose receipt a standing names `named`. The archive holds it for good. A
    /// packet that is not archived yet is still in the log, and the kept receipt proves it.
    pub(in crate::lifecycle) async fn kept_packet(
        &self, db: Db, named: Option<EvidenceDigest>, at: Lsn,
    ) -> Result<Option<CommittedPacket>> {
        let Some(named) = named else { return Ok(None) };
        if let Some(packet) = self.history().packet_at(&self.own, db, at).await?
            && is_of_end(packet.last().0, at.0)
        {
            packet.verify(self.own.log.as_ref()).map_err(StorageRefusal::anomaly)?;
            return Ok(Some(packet));
        }
        let seal = crate::kept_seal::read(&self.records, &self.cell, db, Some(named)).await?
            .ok_or_else(|| Anomaly::from_code(EVIDENCE_MISSING, format!("The receipt that the standing of {db} names is not kept")))?;
        self.proven_packet(db, &seal, at).await.map(Some)
    }

    /// The committed packet that ends at the parked end `at` of `db`. `None` where nobody keeps a receipt of it.
    pub(super) async fn packet_of_end(&self, db: Db, at: Lsn) -> Result<Option<CommittedPacket>> {
        let Some(seal) = self.parked_receipt(db, at).await? else { return Ok(None) };
        self.kept_packet(db, Some(seal.digest()), at).await
    }

    /// The frame of the record of `db` at `at`. The log lets go of a record once the archive has it.
    pub(super) async fn frame_at(&self, db: Db, at: Lsn) -> Result<Option<Frame>> {
        if !receipt_step::has_record(at.0) { return Ok(None); }
        if let Some(packet) = self.history().packet_at(&self.own, db, at).await? { return Ok(packet.frame(at).cloned()); }
        let mut records = self.own.log.read(DatabaseId::from(db.0), at, at).map_err(StorageRefusal::anomaly)?;
        Ok(records.try_next().await.map_err(StorageRefusal::anomaly)?.map(|(_, frame)| frame))
    }

    /// The receipt of the packet at which the log of `db` is parked: the kept one, and else that of the archived packet.
    pub(super) async fn parked_receipt(&self, db: Db, at: Lsn) -> Result<Option<KeptSeal>> {
        if !receipt_step::has_record(at.0) { return Ok(None); }
        if let Some(ParkedSeal { sealed, .. }) = self.records.parked_seal(&self.cell, db).await? {
            let cursor = self.own.log.verify_commit_proof(DatabaseId::from(db.0), sealed.proof()).map_err(StorageRefusal::anomaly)?;
            if is_of_end(cursor.through().0, at.0) { return Ok(Some(sealed)); }
        }
        let archived = self.history().packet_at(&self.own, db, at).await?;
        Ok(archived.filter(|packet| is_of_end(packet.last().0, at.0)).map(|packet| KeptSeal::of_packet(&packet)))
    }

    /// Keeps the receipt of the end at which the writer of `writer_epoch` parked `db`, and answers its name. `last` is the last
    /// packet that this writer committed. One that committed nothing parked at the end that it found, whose receipt is kept again
    /// under its own epoch. `None` where nobody keeps a receipt of that end.
    pub(super) async fn keep_receipt(
        &self, db: Db, writer_epoch: u64, at: Lsn, last: Option<&VerifiedAppend>,
    ) -> Result<Option<EvidenceDigest>> {
        let own = last.filter(|last| is_of_end(last.cursor().through().0, at.0)).map(KeptSeal::of);
        let sealed = match own {
            Some(own) => own,
            None => match self.parked_receipt(db, at).await? {
                Some(found) => found,
                None => return Ok(None),
            },
        };
        crate::kept_seal::keep(&self.records, &self.cell, db, &ParkedSeal { writer_epoch, sealed }).await.map(Some)
    }

    /// The end `at` of a parked log as the cut of a suspension that the record takes at `successor`. A suspension without a receipt
    /// could never be answered, so it is refused before the record takes it. No packet holds position zero, and a receipt
    /// without one is good for version zero only.
    pub(super) fn suspension_cut(
        &self, at: Lsn, successor: u64, end: EndRecord, sealed: Option<EvidenceDigest>,
    ) -> Result<SuspensionCut> {
        if !receipt_step::cut_proven(sealed.is_some(), at.0, end.version.0) { return Err(no_receipt()); }
        Ok(end.cut(at, successor))
    }
}

pub(super) fn no_receipt() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED, "No receipt proves the end that the suspension names")
}
