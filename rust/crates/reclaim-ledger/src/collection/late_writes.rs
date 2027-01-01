//! What a cut-off writer stored after the disposal of its database swept its names for the last time.

use rtdb_value::error::public;
use rtdb_unit_contract::{error::Error as StorageError, key::ObjectKey};
use rtdb_keys::{keyrings::key_error, names::{KeyringId, UnitSeal}};
use crate::deadline::Observation;
use rtdb_reclaim::{Look, NameEvidence, RingClaims};
use rtdb_store::ObjectRead;
use rtdb_unit_contract::writer_kind::EndMark;
use rtdb_unit_store::{ending, publication::claims::Claimant};
use rtdb_value::error::{Anomaly, Kind, Result, UnavailableKind};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

use super::{
    Claim, CollectionRecords, DisposalSettled, staged_payload::regions,
    late_claim::{self, By, CutStep, Step, Told},
    late_key::{BeforeCut, Cut, NameStep, Probe, after_failed_cut, before_cut, is_gone, name_step},
};

/// How far the writes that landed after the last sweep are destroyed.
#[derive(Debug)]
pub enum LateWrites {
    /// The last write of the cut-off writer can still land, so a listing now would not be the last one.
    Awaited,
    /// The key of these objects is damaged, or it also opens an object that nobody claims. All others are destroyed.
    Damaged(BTreeSet<ObjectKey>),
    /// No key of a late write is left in either region.
    Destroyed,
}

struct LateRings {
    rings: BTreeMap<KeyringId, (BTreeSet<ObjectKey>, Vec<Claim>)>,
    others: BTreeSet<KeyringId>,
    answered: rtdb_blob::Observed,
}

impl CollectionRecords<'_> {
    /// Lists the uploads and the staged payloads of `database` once more, after the last write of its cut-off writer, and
    /// destroys the key of each. An upload counts from its claim on, so one that lands after this opens nowhere either. The
    /// sweep of the disposal released every claim and every custody record, so whatever stands here came after it and no root
    /// names it. No lease is recorded: only the writer held such a key, and `settled` counts its leases. The stored bytes stay,
    /// and nothing opens them.
    ///
    /// A writer that slept longer still gets no claim, because the disposal closed them, so it stores nothing. What stands
    /// here is a claim that was refused, or an upload whose claim is older than that mark. An erase job has a mark of its own,
    /// and its refused claims are released here too.
    pub async fn destroy_late_writes(&self, database: Uuid, settled: &DisposalSettled, now: Observation) -> Result<LateWrites> {
        let verdict = settled.lease_deadline.after_late_writes().map(|end| end.judge(now));
        if !crate::deadline_step::witnessed_past_step(verdict) {
            return Ok(LateWrites::Awaited);
        }
        let (mut damaged, mut failed) = self.destroy_late_payloads(database).await?;
        self.destroy_late_rings(database, &mut damaged, &mut failed).await?;
        Self::late_report(failed, damaged)
    }

    async fn destroy_late_rings(
        &self, database: Uuid, damaged: &mut BTreeSet<ObjectKey>, failed: &mut Option<Anomaly>,
    ) -> Result<()> {
        let LateRings { rings, others, answered } = self.late_rings(database).await?;
        for (ring, (uploads, claims)) in rings {
            let Some(object) = uploads.first() else { continue };
            let cut = self.destroy_late_ring(ring, object, &uploads, RingClaims::read(others.contains(&ring), answered)).await;
            if record_cut(object, cut, damaged, failed) {
                self.release_claims(database, &claims).await?;
            }
        }
        Ok(())
    }

    fn late_report(failed: Option<Anomaly>, damaged: BTreeSet<ObjectKey>) -> Result<LateWrites> {
        match late_claim::told(failed, !damaged.is_empty()) {
            Told::Again(error) => Err(error),
            Told::Destroyed => Ok(LateWrites::Destroyed),
            Told::Damaged => Ok(LateWrites::Damaged(damaged)),
        }
    }

    async fn destroy_late_payloads(&self, database: Uuid) -> Result<(BTreeSet<ObjectKey>, Option<Anomaly>)> {
        let (mut damaged, mut failed) = (BTreeSet::new(), None);
        let mut walk = rtdb_blob::ListingWalk::begin();
        while let Some(page) = self.staged_payload_page(database, &mut walk).await? {
            for payload in page {
                let object = ObjectKey::new(payload.address.to_string())?;
                let cut = self.destroy_late_key(&object, payload.seal).await;
                if record_cut(&object, cut, &mut damaged, &mut failed) {
                    self.forget_staged_payload(database, payload.address).await?;
                }
            }
        }
        Ok((damaged, failed))
    }

    fn claim_owner(claimant: Claimant) -> By {
        match claimant {
            Claimant::WriterEpoch { .. } | Claimant::Rewrite(_) => By::Writer,
            Claimant::EraseJob { .. } => By::EraseJob,
            Claimant::LogTail { .. } => By::LogTail,
        }
    }

    async fn late_rings(&self, database: Uuid) -> Result<LateRings> {
        let mut rings: BTreeMap<KeyringId, (BTreeSet<ObjectKey>, Vec<Claim>)> = BTreeMap::new();
        let claims = self.claims_listing(database).await?;
        let answered = claims.answered();
        let mut others = BTreeSet::new();
        // Asked after the list. The sweep that wrote the mark was over only with no claim left, so under it every claim of an
        // erase job that stands here was refused. Its job stored nothing under it.
        let erases_ended = ending::is_closed(self.store, database, EndMark::Erases).await?;
        for claim in claims.into_value().into_values().flatten() {
            let by = Self::claim_owner(claim.claimant);
            match late_claim::step(by, claim.ring, erases_ended) {
                // An erase job is no writer of this database, and a relative may read its patch.
                Step::Keep(ring) => others.extend(ring),
                Step::Destroy(ring) => {
                    let (uploads, claims) = rings.entry(ring).or_default();
                    uploads.insert(claim.object.clone());
                    claims.push(claim);
                }
                // An upload without a keyring holds no row. The log can name a payload that a relative staged, and one of this
                // writer has its custody record.
                Step::Release => self.release_claims(database, &[claim]).await?,
            }
        }
        Ok(LateRings { rings, others, answered })
    }

    /// Destroys the keyring that the claims of `uploads` name, whether or not an upload landed. A writer claims an upload
    /// before it creates the keyring and before it sends the bytes, and it can do both long after this. The tombstone refuses
    /// the keyring then, and no key opens the bytes. `object` is one of `uploads` and names them in an error.
    ///
    /// Only this writer sealed under the keyring, so it names nothing else that opens. If it does, that object may be needed:
    /// nothing is destroyed, and an operator is told. While an erase job has a claim under it, the next pass asks again.
    async fn destroy_late_ring(
        &self, ring: KeyringId, object: &ObjectKey, uploads: &BTreeSet<ObjectKey>, others: RingClaims,
    ) -> Result<()> {
        let keys = self.store.keys();
        let inventory = match keys.inventory(ring).await {
            Ok(Some(inventory)) => inventory,
            // Both regions hold its tombstone.
            Ok(None) => return Ok(()),
            Err(error) => return self.unless_family_gone(ring, object, error).await,
        };
        let mut shown = BTreeMap::new();
        for listed in inventory.names().into_iter().flatten() {
            let name = ObjectKey::new(listed)?;
            let probe = self.late_probe(&name, uploads).await?;
            let evidence = Self::late_evidence(object, &name, name_step(probe, inventory.opens(listed)))?;
            shown.insert(listed.clone(), evidence);
        }
        inventory.condemn(others, &shown).map_err(|kept| kept.refusal())?.retire().await?;
        self.confirm_cut(object, ring, Cut::Nothing).await
    }

    async fn late_probe(&self, name: &ObjectKey, uploads: &BTreeSet<ObjectKey>) -> Result<Probe> {
        if uploads.contains(name) { return Ok(Probe::Upload); }
        Ok(match self.store.read_object(name, ObjectRead::Range(0..1)).await {
            Err(StorageError::MissingObject(_)) => Probe::Missing,
            Err(StorageError::KeyPunctured { .. }) => Probe::Punctured,
            Ok(_) => Probe::Present,
            Err(error) => return Err(error.into()),
        })
    }

    fn late_evidence(object: &ObjectKey, name: &ObjectKey, step: NameStep) -> Result<NameEvidence> {
        Ok(match step {
            NameStep::Absent => NameEvidence::judge(Look::Absent, false, Look::NotKnown, false),
            NameStep::GivenUp => NameEvidence::GivenUp,
            NameStep::Lost => return Err(StorageError::CorruptUnit {
                key: object.to_string(), reason: format!("The keyring of this late upload also opens {name}, which nobody claims and the store has lost"),
            }.into()),
            NameStep::Unclaimed => return Err(StorageError::CorruptUnit {
                key: object.to_string(), reason: format!("The keyring of this late upload also opens {name}, which nobody claims"),
            }.into()),
        })
    }

    async fn destroy_late_key(&self, object: &ObjectKey, seal: UnitSeal) -> Result<()> {
        let (keys, ring) = (self.store.keys(), seal.ring());
        match before_cut(regions(keys.settle(ring).await?)) {
            BeforeCut::Done => return Ok(()),
            BeforeCut::Puncture => {}
            BeforeCut::Retry => return Err(unsettled(object)),
        }
        if let Err(error) = self.store.puncture_object(object, seal).await {
            return self.unless_family_gone(ring, object, error).await;
        }
        self.confirm_cut(object, ring, Cut::Object).await
    }

    async fn confirm_cut(&self, object: &ObjectKey, ring: KeyringId, cut: Cut) -> Result<()> {
        let settled = regions(self.store.keys().settle(ring).await?);
        is_gone(cut, settled).then_some(()).ok_or_else(|| unsettled(object))
    }

    /// The last member of a family takes the family's key along, and every keyring is wrapped by it. Then `error`, by which the
    /// key home refused `ring`, says that nothing opens.
    async fn unless_family_gone(&self, ring: KeyringId, object: &ObjectKey, error: StorageError) -> Result<()> {
        let retired = match &error {
            StorageError::KeyPunctured { .. } => Some(self.store.keys().lineages()?.retired(ring.lineage).await
                .map_err(|error| key_error(object, error))?),
            _ => None,
        };
        after_failed_cut(error, retired).map_err(Into::into)
    }
}

/// One object that fails holds up no other. A damaged one is for an operator, and any other failure is for the next pass.
fn record_cut(object: &ObjectKey, cut: Result<()>, damaged: &mut BTreeSet<ObjectKey>, failed: &mut Option<Anomaly>) -> bool {
    let corrupt = cut.as_ref().is_err_and(|error| error.has_detail(public::CORRUPT_OBJECT));
    match late_claim::cut_step(failed, cut, corrupt) {
        CutStep::Release => true,
        CutStep::Damage => {
            damaged.insert(object.clone());
            false
        }
        CutStep::Retry => false,
    }
}

fn unsettled(object: &ObjectKey) -> Anomaly {
    Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(),
        format!("The key of the late upload {object} has not settled in both regions"))
}
