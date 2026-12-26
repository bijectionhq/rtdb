//! What a Cell certificate proves once the independent live view confirms it.
//!
//! Each type here has private fields and is made by one check of this module, so holding one is evidence of that check: the
//! exact manifest on the witnessed chain with a database whose bucket is live ([`verify_cell_cut`]), the newest publication
//! ([`verify_latest_cell_cut`]), and a database of it under the settled fence of the lost writer
//! ([`verify_fenced_database_cut`]). The cut of one database is given out only while its own bucket is live, and says nothing
//! about another one.

use std::collections::BTreeMap;

use rtdb_value::{
    counter::{follows, next_u64},
    error::{Anomaly, Kind, NotFoundKind, Result},
    timestamp::Timestamp,
};
use uuid::Uuid;

use super::{
    ClosureLink,
    cell::{CellCertificate, CellManifest, CellRecoveryView, DatabaseCut, LiveBucket, ReaderGrant, WriterFence, buckets_by_database, cell_step},
    fault, verify_issuer_interval,
};
use crate::errors::KEY_HOME;

/// A Cell manifest whose certificate the independent live view confirms, with at least one database that can be restored.
pub struct VerifiedCellCut<'a> {
    manifest: &'a CellManifest,
    digest: [u8; 32],
    /// Each certified bucket's exclusive end under its live class window, or why that cut restores nothing, in manifest order.
    bucket_ends: Vec<Result<Timestamp>>,
    witnessed_now: Timestamp,
}

/// One database's certificate from a whole-Cell cut verified against the independent live view.
/// It carries the bucket end and witness time of that verification, so no consumer re-derives them.
#[derive(Clone, Copy, Debug)]
pub struct CertifiedDatabase<'a> {
    cut: &'a DatabaseCut,
    bucket_end: Timestamp,
    witnessed_now: Timestamp,
}

impl<'a> CertifiedDatabase<'a> {
    pub fn cut(&self) -> &'a DatabaseCut { self.cut }
    /// The exclusive end of the certified bucket, opened from its live class window.
    pub fn bucket_end(&self) -> Timestamp { self.bucket_end }
    /// The witnessed time of the view against which the cut was verified.
    pub fn witnessed_now(&self) -> Timestamp { self.witnessed_now }
}

impl<'a> VerifiedCellCut<'a> {
    pub fn manifest(&self) -> &'a CellManifest {
        self.manifest
    }
    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }

    pub fn witnessed_now(&self) -> Timestamp {
        self.witnessed_now
    }

    /// The cut of one database, if it still restores that database.
    pub fn database(&self, id: Uuid) -> Result<&'a DatabaseCut> {
        self.entry(id).map(|(cut, _)| cut)
    }

    /// Each cut that still restores its database, with the time of the census that certified it.
    pub fn living(&self) -> impl Iterator<Item = (&'a DatabaseCut, Timestamp)> {
        let manifest = self.manifest;
        manifest.databases.iter().zip(&self.bucket_ends).filter(|(_, end)| end.is_ok())
            .filter_map(move |(cut, _)| Some((cut, manifest.census_of(cut.bucket.database)?)))
    }

    /// The verified certificate of one database, with its live bucket end and the view's witness time.
    pub fn certified(&self, id: Uuid) -> Result<CertifiedDatabase<'a>> {
        let (cut, bucket_end) = self.entry(id)?;
        Ok(CertifiedDatabase { cut, bucket_end, witnessed_now: self.witnessed_now })
    }

    /// The certificate of one database with the end of its bucket.
    fn entry(&self, id: Uuid) -> Result<(&'a DatabaseCut, Timestamp)> {
        let databases = &self.manifest.databases;
        let index = databases.binary_search_by_key(&id, |cut| cut.bucket.database).map_err(|_| uncovered())?;
        let (cut, end) = databases.get(index).zip(self.bucket_ends.get(index)).ok_or_else(uncovered)?;
        Ok((cut, end.clone()?))
    }
}

fn uncovered() -> Anomaly {
    Anomaly::from_code(
        Kind::NotFound(NotFoundKind::IncompleteHistory).code(), "The certified Cell cut holds no image of the requested database",
    )
}

/// The exclusive end of the bucket of `cut`, if its bucket is live among `held` at `now` and the cut is still restorable.
pub(super) fn live_end(cut: &DatabaseCut, held: &BTreeMap<Uuid, Vec<&LiveBucket>>, now: Timestamp) -> Result<Timestamp> {
    let mut matches = held.get(&cut.bucket.database).into_iter().flatten().filter(|live| live.bucket == cut.bucket);
    let live = match cell_step::opening(matches.next(), matches.next().is_some()) {
        cell_step::Opening::Absent => return Err(Anomaly::from_code(
            Kind::NotFound(NotFoundKind::KeyExpired).code(),
            "A certified recovery generation is unavailable",
        )),
        cell_step::Opening::Repeated => return Err(fault("The Cell witness repeats a recovery bucket")),
        cell_step::Opening::Unique(live) => live,
    };
    cut.check_live(live, now)?;
    cut.bucket.end(live.window)
}

/// Refuses the cuts of a Cell only when none of them restores its database, by the first refusal.
pub(super) fn one_lives<T>(judged: &[Result<T>]) -> Result<()> {
    match cell_step::collective_refusal(judged) {
        Some(refused) => Err(refused.clone()),
        None => Ok(()),
    }
}

pub fn verify_cell_cut<'a>(
    certificate: &'a CellCertificate,
    expected_cell: &str,
    view: &CellRecoveryView,
) -> Result<VerifiedCellCut<'a>> {
    let manifest = &certificate.manifest;
    let digest = manifest.digest()?;
    if !cell_step::witness_bound(
        expected_cell == manifest.cell, view.cell == manifest.cell,
        view.head.issuer.as_u128(), certificate.before.issuer.as_u128(), view.now.0,
    ) {
        return Err(fault("Cell recovery certificate disagrees with the witnessed Cell"));
    }
    let position =
        next_u64(certificate.before.position, || fault("Cell witness position exhausted"))?;
    let manifest_link = ClosureLink { before: certificate.before, position, effect: digest };
    if certificate.successors.iter().any(|link| !follows(link.position, link.before.position)) {
        return Err(fault("Cell recovery witness suffix is not contiguous"));
    }
    verify_issuer_interval(manifest_link.after()?, view.head, &certificate.successors)?;
    let held = buckets_by_database(&view.live_buckets);
    let bucket_ends: Vec<_> = manifest.databases.iter().map(|cut| live_end(cut, &held, view.now)).collect();
    one_lives(&bucket_ends)?;
    Ok(VerifiedCellCut { manifest, digest, bucket_ends, witnessed_now: view.now })
}

pub fn verify_latest_cell_cut<'a>(
    certificate: &'a CellCertificate,
    cell: &str,
    view: &CellRecoveryView,
) -> Result<VerifiedCoverage<'a>> {
    let verified = verify_cell_cut(certificate, cell, view)?;
    if !cell_step::manifest_selected(view.latest.as_ref(), &verified.digest()) {
        return Err(fault("Cell coverage is not the latest witnessed publication"));
    }
    Ok(VerifiedCoverage(verified))
}

/// The verified cut of the newest publication that the view saw.
pub struct VerifiedCoverage<'a>(VerifiedCellCut<'a>);

impl<'a> VerifiedCoverage<'a> {
    pub fn cut(&self) -> &VerifiedCellCut<'a> {
        &self.0
    }
}

/// One database selected by the current Cell manifest and its independently witnessed loss fence.
/// The selection judges no time: a caller reads under it only once [`ReaderGrant::admit_reader`] admits a fresh keeper
/// round.
pub struct FencedDatabaseCut<'a> {
    cut: VerifiedCellCut<'a>,
    database: &'a DatabaseCut,
    grant: &'a ReaderGrant,
}

impl<'a> FencedDatabaseCut<'a> {
    pub fn cell_cut(&self) -> &VerifiedCellCut<'a> { &self.cut }
    pub fn database(&self) -> &'a DatabaseCut { self.database }
    pub fn fence(&self) -> &'a WriterFence { &self.grant.fence }
    pub fn grant(&self) -> &'a ReaderGrant { self.grant }
}

pub fn verify_fenced_database_cut<'a>(
    certificate: &'a CellCertificate, cell: &str, manifest_digest: [u8; 32], database: Uuid, view: &'a CellRecoveryView,
) -> Result<FencedDatabaseCut<'a>> {
    let VerifiedCoverage(cut) = verify_latest_cell_cut(certificate, cell, view)?;
    if !cell_step::manifest_selected(Some(&manifest_digest), &cut.digest()) {
        return Err(Anomaly::from_code(KEY_HOME, "The requested recovery manifest is no longer selected"));
    }
    let fence = view.fence()
        .ok_or_else(|| Anomaly::from_code(KEY_HOME, "The source writer is not fenced"))?;
    let grant = fence.verify(&cut, view).map_err(|_| fault("Witnessed writer fence disagrees with the settled loss"))?;
    let database = cut.database(database)?;
    Ok(FencedDatabaseCut { cut, database, grant })
}
