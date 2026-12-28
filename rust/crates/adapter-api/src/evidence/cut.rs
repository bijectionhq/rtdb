//! Where an answer that is not a commit comes from: which database, which cut and which writer.
//!
//! These are further checks of [`ReplyVerifier`], so they start from the cell, the database and the writer authority the
//! caller already holds. All are synchronous and ask no node.
//!
//! What they show. A writer the cell certified for this database signed that its log was committed at or past the answer's
//! cut. For an answer that is not rows, the pool signer also signed the whole answer, what was asked and that cut.
//!
//! What stays trusted. That the contents are the database's true contents at the cut and that nothing was left out, that the
//! cut is the newest one, and the cut's time, are the serving node's word. No RTDB root commits to a table's current rows in
//! a form a short proof could open, so a signature over the rows would only repeat that node's word. A server refuses
//! `ReadRequest.require_audit_proof`, because no log record holds what a proof for a single row would need.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod judge;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod ancestry;

use rtdb_frame_evidence::certificate::{CertifiedSegment, Invalid};
use rtdb_trust::capability::PoolSignerSlot;
use rtdb_value::error::Result;

use super::answer::{self, Origin};
use super::certificate::{required, told_cut};
use super::reply::ReplyVerifier;
use crate::{peer::observation::v1 as cell, v1::tables as proto};
pub use judge::CutStanding;
use judge::{SignedTip, continues, reaches};

/// What a writer's signature shows of an answer's cut.
#[derive(Clone, Debug)]
#[must_use]
pub struct SignedThrough {
    pub standing: CutStanding,
    /// The version through which the writer signed that its log was committed, or its log position when the reply carried no
    /// frame, which is at or below that version. Absent while the segment holds no batch.
    pub committed: Option<u64>,
}

impl SignedThrough {
    /// Refuses an answer whose cut no signature shows committed.
    pub fn committed(self) -> Result<Self> {
        judge::committed_only(self.standing, self).ok_or_else(|| Invalid::Downgrade.anomaly())
    }
}

impl ReplyVerifier<'_> {
    /// Verifies that a certified writer of this database signed a history that reaches `cut`.
    pub fn signed_cut(&self, signed: &proto::SignedCut, cut: &proto::Cut) -> Result<SignedThrough> {
        let cut = told_cut(cut)?;
        if !cut_step::same_database(u128::from_be_bytes(cut.database), u128::from_be_bytes(self.database)) { return Err(Invalid::Identity.anomaly()); }
        let [id, genesis, seal] = required(&signed.proof)?.batch_fields().ok_or_else(|| Invalid::Malformed.anomaly())?;
        let segment = CertifiedSegment::decode(id, genesis, self.writers).map_err(Invalid::anomaly)?;
        if !cut_step::segment_matches(segment.cell() == self.cell, segment.database() == self.database) { return Err(Invalid::Identity.anomaly()); }
        let tip = signed_tip(signed, &segment, seal)?;
        let standing = reaches(tip, segment.opened_after(), cut.position).ok_or_else(|| Invalid::Downgrade.anomaly())?;
        Ok(SignedThrough { standing, committed: tip.map(|tip| tip.commit) })
    }

    /// Verifies the signed cut of a page whose request set `ReadRequest.signed_cut`. A page without one is refused.
    pub fn read_page(&self, page: &proto::ReadPage) -> Result<SignedThrough> {
        self.signed_cut(present(&page.signed_cut)?, required(&page.cut)?)
    }

    /// Verify the pool statement for this database and the signed path to the erase issuer.
    pub fn erasure_certificate<'p>(
        &self, reply: &'p proto::EraseStatusReply, erasure: &[u8; 16], pool: &str, slot: &PoolSignerSlot,
    ) -> Result<(&'p proto::ErasureCertificate, [u8; 16])> {
        let malformed = || Invalid::Malformed.anomaly();
        let Some(proto::erase_status_reply::Outcome::Certificate(certificate)) = &reply.outcome else { return Err(malformed()) };
        if !super::reply_step::same_database(&reply.database_id, &self.database) || certificate.erasure_id.as_ref() != erasure {
            return Err(Invalid::Identity.anomaly());
        }
        certificate.erased_at_micros.ok_or_else(malformed)?;
        proto::erasure_certificate::Status::try_from(certificate.status.ok_or_else(malformed)?).map_err(|_| malformed())?;
        let (position, _) = rtdb_typed_model::submit::erasure_of(*erasure).ok_or_else(malformed)?;
        let mut child = self.database;
        let mut births = Vec::with_capacity(reply.issuer_lineage.len());
        for bytes in &reply.issuer_lineage {
            let evidence = <proto::ReadCutEvidence as prost::Message>::decode(bytes.clone()).map_err(|_| malformed())?;
            let (frame, opened) = super::certificate::birth_frame(&evidence, child)?;
            ReplyVerifier::new(self.cell, child, self.writers).admit_writer(&frame)?;
            let source = opened.birth.point().ok_or_else(malformed)?.cut.basis;
            births.push(ancestry::Birth { child, source: source.database_id(), through: source.position() });
            child = source.database_id();
        }
        if !ancestry::leads_to(self.database, &births, child, position.0) { return Err(Invalid::Identity.anomaly()); }
        answer::verify_erasure(certificate, &self.database, &child, self.origin(pool), slot)?;
        Ok((certificate, child))
    }

    fn origin<'a>(&'a self, pool: &'a str) -> Origin<'a> { Origin { cell: self.cell, pool } }

    fn answer_cut(&self, evidence: &Option<proto::AnswerEvidence>) -> Result<SignedThrough> {
        let evidence = required(evidence)?;
        self.signed_cut(present(&evidence.signed_cut)?, required(&evidence.cut)?)
    }
}

fn signed_tip(signed: &proto::SignedCut, segment: &CertifiedSegment, seal: &[u8]) -> Result<Option<SignedTip>> {
    match cut_step::signed_tip(!seal.is_empty(), signed.frame.is_some()) {
        None => return Err(Invalid::Malformed.anomaly()),
        Some(false) => return Ok(None),
        Some(true) => {}
    }
    let (last, commit) = match &signed.frame {
        Some(frame) => segment.signed_versions(
            seal, &frame.header, &frame.record_leaf, frame.batch_index, &frame.siblings,
        ),
        None => segment.signed_version_floor(seal),
    }.map_err(Invalid::anomaly)?;
    Ok(Some(SignedTip { last: last.0, commit: commit.0 }))
}

/// Verifies the next page of a pool feed and returns the position to hold for the page after it.
///
/// `registered` is the request the feed was opened with. `held` is the position this function returned last, or the one the
/// request named, and is absent for a feed opened without one. The page starts exactly at `held` and covers exactly the
/// registered intervals, and the pool signer of `origin` stated all of it. An accepted run of pages therefore has no gap
/// between pages, and a page cannot drop an interval unsaid.
///
/// That a page holds every change between its two positions stays trusted: the pool's keepers name the databases whose
/// commits they hold, no quorum signs that list, and the signing node could shorten it. A database a page has named is also
/// read at its own head once a period (`rtdb_pool_feed::HeadReads`), which bounds such an omission for it.
pub fn pool_page<'p>(
    page: &'p crate::peer::directory::v1::PoolWatchPage, registered: &crate::peer::directory::v1::PoolWatchRequest, held: Option<&crate::peer::directory::v1::PoolWatchPosition>,
    origin: Origin<'_>, slot: &PoolSignerSlot,
) -> Result<&'p crate::peer::directory::v1::PoolWatchPosition> {
    let position = required(&page.position)?;
    if !cut_step::feed_matches(registered.pool == origin.pool, position.cell == origin.cell, position.pool == origin.pool) {
        return Err(Invalid::Identity.anomaly());
    }
    let point = |position: &[u8]| answer::digest([position]);
    if !continues(
        held.map(|held| point(&held.feed_position)), point(&page.from_feed_position),
        answer::selection(&registered.intervals), answer::selection(&position.intervals),
    ) {
        return Err(Invalid::Feed.anomaly());
    }
    answer::verify_pool_page(page, registered, origin, slot)?;
    page.whole().map_err(|_| Invalid::Malformed.anomaly())?;
    Ok(position)
}

/// Evidence the caller asked for. Its absence is an answer without it, not a malformed one.
fn present<T>(field: &Option<T>) -> Result<&T> {
    field.as_ref().ok_or_else(|| Invalid::Downgrade.anomaly())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_trust::capability::PoolSigner;

    use super::*;

    #[test]
    fn only_a_signed_commit_counts() {
        let committed = |tip| reaches(tip, 7, 7).and_then(|standing| judge::committed_only(standing, 7));
        assert_eq!(committed(None), None);
        assert_eq!(committed(Some(SignedTip { last: 7, commit: 6 })), None);
        assert_eq!(committed(Some(SignedTip { last: 7, commit: 7 })), Some(7));
    }

    #[test]
    fn a_feed_page_is_accepted_only_where_the_reader_stands_and_for_what_it_registered() {
        let (signer, origin) = (PoolSigner::new(1, &[7; 32]), Origin { cell: "cell", pool: "pool" });
        let slot = signer.slot();
        let interval = |start: &'static [u8]| proto::FeedKeyInterval { start: Bytes::from_static(start), end: None };
        let registered = crate::peer::directory::v1::PoolWatchRequest { pool: "pool".into(), intervals: vec![interval(b"a"), interval(b"b")], ..Default::default() };
        let position = |at: &'static [u8], intervals: &[proto::FeedKeyInterval]| crate::peer::directory::v1::PoolWatchPosition {
            cell: "cell".into(), pool: "pool".into(), intervals: intervals.to_vec(), feed_position: Bytes::from_static(at), ..Default::default()
        };
        let page = |from: &'static [u8], to: &'static [u8], intervals: &[proto::FeedKeyInterval]| {
            let mut page = crate::peer::directory::v1::PoolWatchPage {
                position: Some(position(to, intervals)), from_feed_position: Bytes::from_static(from), ..Default::default()
            }.counted();
            answer::seal_pool_page(&mut page, &registered.intervals, origin, &signer).unwrap();
            page
        };
        let all = &registered.intervals;
        let first = page(b"1", b"2", all);
        let held = pool_page(&first, &registered, None, origin, &slot).unwrap();
        assert!(pool_page(&page(b"2", b"3", all), &registered, Some(held), origin, &slot).is_ok());
        assert!(pool_page(&page(b"3", b"4", all), &registered, Some(held), origin, &slot).is_err(), "a page was skipped");
        assert!(pool_page(&page(b"2", b"3", &all[..1]), &registered, Some(held), origin, &slot).is_err(), "an interval was dropped");

        let mut dropped = page(b"2", b"3", all);
        dropped.shard_horizons.push(Default::default());
        assert!(pool_page(&dropped, &registered, Some(held), origin, &slot).is_err(), "the statement binds the whole page");
        assert!(pool_page(&first, &registered, None, Origin { cell: "elsewhere", ..origin }, &slot).is_err());
        assert!(pool_page(&first, &registered, None, origin, &PoolSigner::new(2, &[7; 32]).slot()).is_err());
        let unsigned = crate::peer::directory::v1::PoolWatchPage { seal: Bytes::new(), ..first };
        assert!(pool_page(&unsigned, &registered, None, origin, &slot).is_err());
    }
}
