//! Where a database comes from and which restores it went through, by the records that its writers signed.
//!
//! A certified writer signed the birth and the marker of each restore that is shown, and every marker names the one before it. So
//! no restore can be left out between two that are shown. Three things stay the server's word: that the first one shown is the
//! newest, that the restores before a floor are out of retention, and that a marker was committed.

use {rtdb_frame_evidence::{certificate::{Invalid, SealedFrame}, frame_facts::{AlignedFacts, FrameFacts as _}, frame_header::{RestoredControlFields, RestoredRecordOpening}, chain_page::{ChainPage, ClaimedEnd, RestoreChainStart}, retained::Anchor}, rtdb_history::lineage::Birth};
use rtdb_storage_encoding::coord::{DatabaseId, Version};
use rtdb_value::error::Result;

use super::{certificate::{required, sealed_frame}, reply::ReplyVerifier};
use crate::admin::observation::v1 as cell;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lineage_w41_step;
use lineage_w41_step::Claim;

/// The records of one database's lineage, in the form in which they are kept.
#[derive(Clone, PartialEq, prost::Message)]
pub struct LineageEvidence {
    #[prost(message, optional, tag = "1")]
    pub birth: Option<cell::BirthEvidence>,
    /// The newest first.
    #[prost(message, repeated, tag = "2")]
    pub restores: Vec<cell::SealedRestore>,
    /// The version below which the server showed no more restores. Absent where the last one shown is the first after the birth.
    #[prost(uint64, optional, tag = "3")]
    pub floor: Option<u64>,
}

/// What the signatures of a [`LineageEvidence`] show.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lineage {
    pub birth: Birth,
    /// The digest of the header of the birth's record.
    pub birth_digest: [u8; 32],
    /// The version of the birth's own record.
    pub born_at: Version,
    /// The newest first. Each names the one after it as its predecessor.
    pub restores: Vec<RestoredControlFields>,
}

impl ReplyVerifier<'_> {
    /// Verifies the birth and the restores of this database under writers that the cell certified for it.
    pub fn lineage(&self, evidence: &LineageEvidence) -> Result<Lineage> {
        let (first, birth) = self.born(required(&evidence.birth)?)?;
        let opened = first.verified_opening().map_err(Invalid::anomaly)?;
        let born_at = AlignedFacts.home_version(&opened)?;
        let anchor = Anchor { birth_position: opened.at(), birth_version: born_at, recorded: opened.at(), floor: Version(0) };
        let restores = evidence.restores.iter().map(|entry| self.restore(entry, &first, &anchor)).collect::<Result<Vec<_>>>()?;
        one_chain(DatabaseId(self.database), &restores, evidence.floor)?;
        Ok(Lineage { birth, birth_digest: opened.opening().header.digest(), born_at, restores })
    }

    /// Opens one marker. Only the plaintext under the signed digest counts, and never the same fields beside it.
    fn restore(&self, entry: &cell::SealedRestore, first: &SealedFrame, anchor: &Anchor) -> Result<RestoredControlFields> {
        let malformed = || Invalid::Malformed.anomaly();
        let frame = sealed_frame(required(&entry.sealed)?, required(&entry.frame)?)?;
        self.admit_writer(&frame)?;
        let marker = frame.verified_opening().map_err(Invalid::anomaly)?;
        let commitment = AlignedFacts.restore_commitment(&marker)?.ok_or_else(malformed)?;
        let wire = required(&entry.opening)?;
        let salt: [u8; 32] = wire.salt.as_ref().try_into().map_err(|_| malformed())?;
        let opening = RestoredRecordOpening::from_plaintext(salt, &wire.plaintext)?;
        // `admit_writer` has held both frames to this cell and database.
        let same_feed = frame.genesis.log_ref.same_log(&first.genesis.log_ref);
        if !lineage_w41_step::is_restore(opening.verifies_commitment(&commitment)?, anchor.admits(&opening.fields, true, same_feed)) {
            return Err(Invalid::Identity.anomaly());
        }
        Ok(opening.fields)
    }
}

fn one_chain(database: DatabaseId, restores: &[RestoredControlFields], floor: Option<u64>) -> Result<()> {
    let broken = || Invalid::Feed.anomaly();
    let page = ChainPage::open(database, RestoreChainStart::FromHead(restores.first())).ok_or_else(broken)?
        .read(restores, |fields| Ok::<_, std::convert::Infallible>(*fields)).map_err(|_| broken())?;
    let end = match lineage_w41_step::claim_of(floor) {
        Claim::Birth => ClaimedEnd::Birth,
        Claim::Floor(version) => ClaimedEnd::Floor(version),
    };
    page.finish(end).map(drop).ok_or_else(broken)
}
