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

use rtdb_history::certificate::{CertifiedSegment, Invalid};
use rtdb_trust::capability::PoolSignerSlot;
use rtdb_value::error::Result;

use super::answer::{self, Origin};
use super::certificate::{AppliedOpening, exact_frame_at, required, told_cut};
use super::reply::ReplyVerifier;
use crate::{cell::v1 as cell, data::v1 as proto};
pub use judge::CutStanding;
use judge::{SignedTip, continues, reaches};

/// What a writer's signature shows of an answer's cut.
#[derive(Clone, Debug)]
#[must_use]
pub struct SignedThrough {
    /// The segment and its certified writer. Keep it and name [`CertifiedSegment::id`] in the next request's
    /// `SignedCutRequest.held_segment`: that reply omits the genesis and its check needs one signature.
    pub segment: CertifiedSegment,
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
    /// `held` is a segment an earlier check returned; it serves a reply that omits the genesis.
    pub fn signed_cut(&self, signed: &proto::SignedCut, cut: &proto::Cut, held: Option<&CertifiedSegment>) -> Result<SignedThrough> {
        let cut = told_cut(cut)?;
        if !cut_step::same_database(u128::from_be_bytes(cut.database), u128::from_be_bytes(self.database)) { return Err(Invalid::Identity.anomaly()); }
        let segment = match held.and_then(|held| cut_step::held_segment(held, held.id(), &signed.segment_id)) {
            Some(held) => held.clone(),
            None => CertifiedSegment::decode(&signed.segment_id, &signed.genesis, self.writers).map_err(Invalid::anomaly)?,
        };
        if !cut_step::segment_matches(segment.cell() == self.cell, segment.database() == self.database) { return Err(Invalid::Identity.anomaly()); }
        let tip = signed_tip(signed, &segment)?;
        let standing = reaches(tip, segment.opened_after(), cut.position).ok_or_else(|| Invalid::Downgrade.anomaly())?;
        Ok(SignedThrough { segment, standing, committed: tip.map(|tip| tip.commit) })
    }

    /// Verifies the signed cut of a page whose request set `ReadRequest.signed_cut`. A page without one is refused.
    pub fn read_page(&self, page: &proto::ReadPage, held: Option<&CertifiedSegment>) -> Result<SignedThrough> {
        self.signed_cut(present(&page.signed_cut)?, required(&page.cut)?, held)
    }

    /// Verifies the pending status of `erasure`: the pool signer of `pool` stated it, at a cut a certified writer signed. An
    /// ancestor can have issued the erase, and then its signed births have to show that ([`Self::erase_issuer`]).
    pub fn pending_erase(
        &self, reply: &proto::EraseStatusReply, erasure: &[u8], pool: &str, slot: &PoolSignerSlot,
    ) -> Result<SignedThrough> {
        let Some(proto::erase_status_reply::Outcome::Pending(pending)) = &reply.outcome else { return Err(Invalid::Malformed.anomaly()) };
        self.erase_issuer(reply, required(&pending.erased)?, erasure)?;
        answer::verify_pending(pending, &self.database, erasure, self.origin(pool), slot)?;
        self.answer_cut(&pending.evidence)
    }

    /// Verifies the answer that `erasure` was carried out and can not be proved, and gives it with the database that issued the
    /// erase, judged as in [`Self::pending_erase`]. An answer that names no missing line is refused. It proves only that the pool
    /// said so: the caller must not count the erase as purged, nor its content as destroyed while `may_remain` names a database.
    pub fn unproven_erase<'p>(
        &self, reply: &'p proto::EraseStatusReply, erasure: &[u8], pool: &str, slot: &PoolSignerSlot,
    ) -> Result<(&'p proto::EraseUnproven, [u8; 16])> {
        let Some(proto::erase_status_reply::Outcome::Unproven(unproven)) = &reply.outcome else { return Err(Invalid::Malformed.anomaly()) };
        if !cut_step::names_missing(unproven.missing.len()) { return Err(Invalid::Malformed.anomaly()); }
        let issuer = self.erase_issuer(reply, required(&unproven.erased)?, erasure)?;
        answer::verify_unproven(unproven, &self.database, erasure, self.origin(pool), slot)?;
        self.answer_cut(&unproven.evidence)?;
        unproven.whole().map_err(|_| Invalid::Malformed.anomaly())?;
        Ok((unproven, issuer))
    }

    /// Verifies the receipt of `erasure`, whose purge is complete, and answers it with the database that issued the erase. The pool
    /// signer of `pool` in this cell sealed the receipt. Where its issuer is not this database, signed births show that it is an
    /// ancestor whose history this one began with. Another name is never taken on the node's word.
    pub fn purged_erase<'p>(
        &self, reply: &'p proto::EraseStatusReply, erasure: &[u8], pool: &str, slot: &PoolSignerSlot, homes: super::purge::AcceptedKeyHomes,
    ) -> Result<(&'p proto::PurgeReceipt, [u8; 16])> {
        use proto::erase_status_reply::Outcome;
        let Some(Outcome::Purged(receipt) | Outcome::Retired(receipt)) = &reply.outcome else { return Err(Invalid::Malformed.anomaly()) };
        let issuer = self.erase_issuer(reply, required(&receipt.erased)?, erasure)?;
        let sealed = super::purge::verify_accepting(receipt, slot, homes)?;
        if !cut_step::receipt_matches(receipt.erasure.as_ref() == erasure, sealed.cell == self.cell, sealed.pool == pool) {
            return Err(Invalid::Identity.anomaly());
        }
        Ok((receipt, issuer))
    }

    /// The database that issued the erase of `reply`, which `erased` names: this one, or an ancestor to which the births in the
    /// reply lead. A writer that the cell certified for its child signed each birth.
    fn erase_issuer(&self, reply: &proto::EraseStatusReply, erased: &proto::Cut, erasure: &[u8]) -> Result<[u8; 16]> {
        let malformed = || Invalid::Malformed.anomaly();
        if !super::reply_step::same_database(&reply.database_id, &self.database) { return Err(Invalid::Identity.anomaly()); }
        let erased = told_cut(erased)?;
        let issuer = erased.database;
        let key = rtdb_value::record_field::fixed(erasure).ok_or_else(malformed)?;
        let (position, _) = rtdb_typed::submit::erasure_of(key).ok_or_else(malformed)?;
        if !cut_step::erased_at(erased.position, position.0) { return Err(malformed()); }
        let mut child = self.database;
        let mut births = Vec::with_capacity(reply.issuer_lineage.len());
        for evidence in &reply.issuer_lineage {
            let (frame, opened) = super::certificate::birth_frame(evidence, child)?;
            ReplyVerifier::new(self.cell, child, self.writers).admit_writer(&frame)?;
            let source = opened.birth.point().ok_or_else(malformed)?.cut.basis;
            births.push(ancestry::Birth { child, source: source.database_id(), through: source.position() });
            child = source.database_id();
        }
        if !ancestry::leads_to(self.database, &births, issuer, erased.position) { return Err(Invalid::Identity.anomaly()); }
        Ok(issuer)
    }

    /// Verifies the pin register answered to `request`, as [`Self::pending_erase`] does an erase's status.
    pub fn pin_register(
        &self, reply: &proto::ReadPinRegisterReply, request: &proto::ReadPinRegisterRequest, pool: &str, slot: &PoolSignerSlot,
    ) -> Result<SignedThrough> {
        let Some(proto::read_pin_register_reply::Outcome::Register(register)) = &reply.outcome else {
            return Err(Invalid::Malformed.anomaly());
        };
        if !cut_step::pin_scope(request.database_id.as_ref() == self.database, reply.database_id.as_ref() == self.database) {
            return Err(Invalid::Identity.anomaly());
        }
        answer::verify_register(required(&reply.evidence)?, register, &self.database, &request.accounts, self.origin(pool), slot)?;
        self.answer_cut(&reply.evidence)
    }

    /// Verifies the generations answered to `request`. The reply carries the frame at its cut, so the certified writer signed
    /// the cut itself and its time. `None` at position zero, which no writer signs.
    ///
    /// It does not show the cut committed; [`Self::signed_cut`] with [`SignedThrough::committed`] does.
    pub fn global_generations(
        &self, reply: &proto::ReadGlobalGenerationsReply, request: &proto::ReadGlobalGenerationsRequest, pool: &str, slot: &PoolSignerSlot,
    ) -> Result<Option<AppliedOpening>> {
        let malformed = || Invalid::Malformed.anomaly();
        let cut = required(&reply.cut)?;
        let at_cut = told_cut(cut)?;
        let incarnation = crate::typed::fences::incarnation(&reply.incarnation).map_err(|_| malformed())?;
        if !cut_step::generation_scope(
            super::reply_step::same_database(&request.database_id, &self.database),
            at_cut.database == self.database, incarnation.database.0 == self.database,
        ) {
            return Err(Invalid::Identity.anomaly());
        }
        if !cut_step::generation_cut(request.at, at_cut.position, incarnation.marker.0)
            || !reply.entries.iter().map(|entry| entry.record.as_ref()).eq(request.records.iter().map(Some))
            || !reply.entries.iter().all(|entry| cut_step::generation_visible(entry.generation, at_cut.position))
        {
            return Err(malformed());
        }
        answer::verify_generations(reply, request, self.origin(pool), slot)?;
        self.generation_opening(required(&reply.evidence)?, cut, at_cut.position)
    }

    fn generation_opening(
        &self, evidence: &proto::ReadCutEvidence, cut: &proto::Cut, position: u64,
    ) -> Result<Option<AppliedOpening>> {
        use proto::read_cut_evidence::Anchor;
        let malformed = || Invalid::Malformed.anomaly();
        match &evidence.anchor {
            Some(Anchor::Genesis(_)) if cut_step::genesis_at(position) => Ok(None),
            Some(Anchor::Record(record)) => {
                let (frame, opened) = exact_frame_at(present(&evidence.sealed)?, required(&evidence.frame)?, cut, self.database)?;
                self.admit_writer(&frame)?;
                if record.frame_digest.as_ref() != opened.header_digest { return Err(malformed()); }
                Ok(Some(opened))
            }
            _ => Err(malformed()),
        }
    }

    fn origin<'a>(&'a self, pool: &'a str) -> Origin<'a> { Origin { cell: self.cell, pool } }

    fn answer_cut(&self, evidence: &Option<proto::AnswerEvidence>) -> Result<SignedThrough> {
        let evidence = required(evidence)?;
        self.signed_cut(present(&evidence.signed_cut)?, required(&evidence.cut)?, None)
    }
}

fn signed_tip(signed: &proto::SignedCut, segment: &CertifiedSegment) -> Result<Option<SignedTip>> {
    match cut_step::signed_tip(!signed.seal.is_empty(), signed.frame.is_some()) {
        None => return Err(Invalid::Malformed.anomaly()),
        Some(false) => return Ok(None),
        Some(true) => {}
    }
    let (last, commit) = match &signed.frame {
        Some(frame) => segment.signed_versions(
            &signed.seal, &frame.header, &frame.record_leaf, frame.batch_index, &frame.siblings,
        ),
        None => segment.signed_version_floor(&signed.seal),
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
/// That a page holds every change between its two positions stays trusted: the keeper range owners say which databases of a
/// range advanced, no quorum signs that list, and the signing node could shorten it. A database a page has named is also
/// read at its own head once a period (`rtdb_pool_feed::HeadReads`), which bounds such an omission for it.
pub fn pool_page<'p>(
    page: &'p cell::PoolWatchPage, registered: &cell::PoolWatchRequest, held: Option<&cell::PoolWatchPosition>,
    origin: Origin<'_>, slot: &PoolSignerSlot,
) -> Result<&'p cell::PoolWatchPosition> {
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
    page.whole().and_then(|()| page.owner_counters.as_ref().map_or(Ok(()), cell::OwnerCounterWakes::whole))
        .map_err(|_| Invalid::Malformed.anomaly())?;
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
    fn generation_boundaries_include_the_named_position_and_exclude_future_facts() {
        assert!(cut_step::generation_cut(None, 0, 0));
        assert!(cut_step::generation_cut(Some(7), 7, 7));
        assert!(!cut_step::generation_cut(Some(6), 7, 6));
        assert!(!cut_step::generation_cut(None, 7, 8));
        assert!(cut_step::generation_visible(None, 0));
        assert!(cut_step::generation_visible(Some(7), 7));
        assert!(!cut_step::generation_visible(Some(8), 7));
        assert!(cut_step::genesis_at(0));
        assert!(!cut_step::genesis_at(1));
    }

    #[test]
    fn only_a_matching_segment_can_be_reused_and_only_a_signed_commit_counts() {
        let id = [1; 16];
        assert_eq!(cut_step::held_segment(7, id, &id), Some(7));
        assert_eq!(cut_step::held_segment(7, id, &[1; 15]), None);
        assert_eq!(cut_step::held_segment(7, id, &[2; 16]), None);
        assert_eq!(cut_step::held_segment(7, id, &[1; 17]), None);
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
        let registered = cell::PoolWatchRequest { pool: "pool".into(), intervals: vec![interval(b"a"), interval(b"b")], ..Default::default() };
        let position = |at: &'static [u8], intervals: &[proto::FeedKeyInterval]| cell::PoolWatchPosition {
            cell: "cell".into(), pool: "pool".into(), intervals: intervals.to_vec(), feed_position: Bytes::from_static(at), ..Default::default()
        };
        let page = |from: &'static [u8], to: &'static [u8], intervals: &[proto::FeedKeyInterval]| {
            let mut page = cell::PoolWatchPage {
                position: Some(position(to, intervals)), from_feed_position: Bytes::from_static(from), ..Default::default()
            }.counted();
            answer::seal_pool_page(&mut page, &registered.intervals, false, origin, &signer).unwrap();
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
        let counters = cell::PoolWatchRequest { owner_counters: true, ..registered.clone() };
        assert!(pool_page(&first, &counters, None, origin, &slot).is_err(), "the counters it registered were not answered");
        assert!(pool_page(&first, &registered, None, Origin { cell: "elsewhere", ..origin }, &slot).is_err());
        assert!(pool_page(&first, &registered, None, origin, &PoolSigner::new(2, &[7; 32]).slot()).is_err());
        let unsigned = cell::PoolWatchPage { seal: Bytes::new(), ..first };
        assert!(pool_page(&unsigned, &registered, None, origin, &slot).is_err());
    }
}
