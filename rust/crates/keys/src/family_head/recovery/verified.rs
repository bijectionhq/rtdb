//! What a Cell certificate proves once the independent live view confirms it.
//!
//! Each type here has private fields and is made by one check of this module, so holding one is evidence of that check: the
//! exact manifest on the witnessed chain with every bucket live ([`verify_cell_cut`]), the newest publication
//! ([`verify_latest_cell_cut`]), and a database of it under the settled fence of the lost writer
//! ([`verify_fenced_database_cut`]).

use rtdb_value::{
    error::{Anomaly, Kind, NotFoundKind, Result},
    timestamp::Timestamp,
};
use uuid::Uuid;

use super::{
    ClosureLink,
    cell::{CellCertificate, CellManifest, CellRecoveryView, DatabaseCut, ReaderGrant, WriterFence, buckets_by_database},
    fault, verify_issuer_interval,
};
use crate::errors::KEY_HOME;

/// A Cell manifest whose certificate the independent live view confirms, with every certified bucket live.
pub struct VerifiedCellCut<'a> {
    manifest: &'a CellManifest,
    digest: [u8; 32],
    /// Each certified bucket's exclusive end under its live class window, in manifest order.
    bucket_ends: Vec<Timestamp>,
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

    pub fn database(&self, id: Uuid) -> Result<&'a DatabaseCut> {
        self.entry(id).map(|(cut, _)| cut)
    }

    /// The verified certificate of one database, with its live bucket end and the view's witness time.
    pub fn certified(&self, id: Uuid) -> Result<CertifiedDatabase<'a>> {
        let (cut, bucket_end) = self.entry(id)?;
        Ok(CertifiedDatabase { cut, bucket_end, witnessed_now: self.witnessed_now })
    }

    /// The certificate of one database with the end of its bucket.
    fn entry(&self, id: Uuid) -> Result<(&'a DatabaseCut, Timestamp)> {
        let absent = || fault("Database is absent from the certified Cell cut");
        let databases = &self.manifest.databases;
        let index = databases.binary_search_by_key(&id, |cut| cut.bucket.database).map_err(|_| absent())?;
        databases.get(index).zip(self.bucket_ends.get(index).copied()).ok_or_else(absent)
    }
}

pub fn verify_cell_cut<'a>(
    certificate: &'a CellCertificate,
    expected_cell: &str,
    view: &CellRecoveryView,
) -> Result<VerifiedCellCut<'a>> {
    let manifest = &certificate.manifest;
    let digest = manifest.digest()?;
    if expected_cell != manifest.cell
        || view.cell != manifest.cell
        || view.head.issuer.is_nil()
        || certificate.before.issuer != view.head.issuer
        || view.now == Timestamp::MIN
    {
        return Err(fault("Cell recovery certificate disagrees with the witnessed Cell"));
    }
    let position =
        certificate.before.position.checked_add(1).ok_or_else(|| fault("Cell witness position exhausted"))?;
    let manifest_link = ClosureLink { before: certificate.before, position, effect: digest };
    if certificate.successors.iter().any(|link| link.before.position.checked_add(1) != Some(link.position)) {
        return Err(fault("Cell recovery witness suffix is not contiguous"));
    }
    verify_issuer_interval(manifest_link.after()?, view.head, &certificate.successors)?;
    let mut bucket_ends = Vec::with_capacity(manifest.databases.len());
    let held = buckets_by_database(&view.live_buckets);
    for cut in &manifest.databases {
        let mut matches = held.get(&cut.bucket.database).into_iter().flatten().filter(|live| live.bucket == cut.bucket);
        let live = matches.next().ok_or_else(|| {
            Anomaly::from_code(
                Kind::NotFound(NotFoundKind::KeyExpired).code(),
                "A certified recovery generation is unavailable",
            )
        })?;
        if matches.next().is_some() {
            return Err(fault("The Cell witness repeats a recovery bucket"));
        }
        cut.check_live(live, view.now)?;
        bucket_ends.push(cut.bucket.end(live.window)?);
    }
    Ok(VerifiedCellCut { manifest, digest, bucket_ends, witnessed_now: view.now })
}

pub fn verify_latest_cell_cut<'a>(
    certificate: &'a CellCertificate,
    cell: &str,
    view: &CellRecoveryView,
) -> Result<VerifiedCoverage<'a>> {
    let verified = verify_cell_cut(certificate, cell, view)?;
    if view.latest != Some(verified.digest()) {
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
    if cut.digest() != manifest_digest {
        return Err(Anomaly::from_code(KEY_HOME, "The requested recovery manifest is no longer selected"));
    }
    let fence = view.fence()
        .ok_or_else(|| Anomaly::from_code(KEY_HOME, "The source writer is not fenced"))?;
    let grant = fence.verify(&cut, view).map_err(|_| fault("Witnessed writer fence disagrees with the settled loss"))?;
    let database = cut.database(database).map_err(|_| Anomaly::from_code(
        Kind::NotFound(NotFoundKind::IncompleteHistory).code(), "The selected manifest has no cut for the requested database",
    ))?;
    Ok(FencedDatabaseCut { cut, database, grant })
}
