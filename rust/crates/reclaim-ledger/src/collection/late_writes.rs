//! What a cut-off writer stored after the disposal of its database swept its names for the last time.

use rtdb_blob::{error::Error as StorageError, key::ObjectKey};
use rtdb_keys::{keyrings::{KeyringRegions, key_error}, names::UnitSeal};
use rtdb_log::{Witnessed, deadline::UnreadHead};
use rtdb_unit_store::{publication::claims::Claimant, unit_name::is_unit};
use rtdb_value::error::{Anomaly, FaultKind, Kind, Result, UnavailableKind};
use std::collections::BTreeSet;
use uuid::Uuid;

use super::{Claim, CollectionRecords, DisposalSettled};

/// How far the writes that landed after the last sweep are destroyed.
#[derive(Debug)]
pub enum LateWrites {
    /// The last write of the cut-off writer can still land, so a listing now would not be the last one.
    Awaited,
    /// Nothing says which key opens these objects, or that key is damaged. All others are destroyed.
    Damaged(BTreeSet<ObjectKey>),
    /// No key of a late write is left in either region.
    Destroyed(UnreadHead),
}

impl CollectionRecords<'_> {
    /// Lists the uploads and the staged payloads of `database` once more, after the last write of its cut-off writer, and
    /// destroys the key of each. The sweep of the disposal released every claim and every custody record, so whatever stands
    /// here came after it and no root names it. No lease is recorded: only the writer held such a key, and `settled` counts
    /// its leases. The stored bytes stay, and nothing opens them.
    pub async fn destroy_late_writes(&self, database: Uuid, settled: &DisposalSettled, now: Witnessed) -> Result<LateWrites> {
        let Some(unread) = settled.unread(database, now) else { return Ok(LateWrites::Awaited) };
        let (mut damaged, mut failed) = (BTreeSet::new(), None);
        let mut after = None;
        loop {
            let (page, next) = self.staged_payload_page(database, after.as_ref()).await?;
            for payload in page {
                let object = ObjectKey::new(payload.address.to_string())?;
                match self.destroy_late_key(&object, payload.seal).await {
                    Ok(()) => self.forget_staged_payload(database, payload.address).await?,
                    Err(error) => sort_failure(object, error, &mut damaged, &mut failed),
                }
            }
            let Some(next) = next else { break };
            after = Some(next);
        }
        for (object, mut claims) in self.claims(database).await? {
            // An erase job is no writer of this database, and a relative may read its patch.
            claims.retain(|claim| !matches!(claim.claimant, Claimant::EraseJob { .. }));
            match self.destroy_late_upload(&object, &claims).await {
                Ok(()) => self.release_claims(database, &claims).await?,
                Err(error) => sort_failure(object, error, &mut damaged, &mut failed),
            }
        }
        if let Some(error) = failed { return Err(error); }
        Ok(if damaged.is_empty() { LateWrites::Destroyed(unread) } else { LateWrites::Damaged(damaged) })
    }

    /// Destroys the key of the upload that `claims` announce. An object sealed under another keyring than its claim names is
    /// not that upload, and it stays.
    async fn destroy_late_upload(&self, object: &ObjectKey, claims: &[Claim]) -> Result<()> {
        if !is_unit(object) { return Ok(()); }
        let seal = match self.store.seal_of(object).await {
            Ok(seal) => seal,
            Err(StorageError::MissingObject(_)) => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let uploaded = claims.iter().any(|claim| match claim.claimant {
            Claimant::WriterEpoch { .. } | Claimant::Rewrite(_) => claim.ring == Some(seal.ring()),
            // The log can name a payload that a relative staged. One of this writer has its custody record.
            Claimant::LogTail { .. } | Claimant::EraseJob { .. } => false,
        });
        if uploaded { self.destroy_late_key(object, seal).await } else { Ok(()) }
    }

    async fn destroy_late_key(&self, object: &ObjectKey, seal: UnitSeal) -> Result<()> {
        let (keys, ring) = (self.store.keys(), seal.ring());
        match keys.settle(ring).await? {
            KeyringRegions::Retired => return Ok(()),
            KeyringRegions::Live => {}
            KeyringRegions::Absent | KeyringRegions::Behind => return Err(unsettled(object)),
        }
        match self.store.puncture_object(object, seal).await {
            Ok(()) => match keys.settle(ring).await? {
                KeyringRegions::Live | KeyringRegions::Retired => Ok(()),
                KeyringRegions::Absent | KeyringRegions::Behind => Err(unsettled(object)),
            },
            // The last member of the family took the lineage key along, and every keyring is wrapped by it.
            Err(error @ StorageError::KeyPunctured { .. }) => {
                let gone = keys.lineages().retired(seal.lineage).await.map_err(|error| key_error(object, error))?;
                if gone { Ok(()) } else { Err(error.into()) }
            }
            Err(error) => Err(error.into()),
        }
    }
}

/// One object that fails holds up no other. A damaged one is for an operator, and any other failure is for the next pass.
fn sort_failure(object: ObjectKey, error: Anomaly, damaged: &mut BTreeSet<ObjectKey>, failed: &mut Option<Anomaly>) {
    if error.is(&Kind::Fault(FaultKind::CorruptObject)) {
        damaged.insert(object);
    } else {
        failed.get_or_insert(error);
    }
}

fn unsettled(object: &ObjectKey) -> Anomaly {
    Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(),
        format!("The key of the late upload {object} has not settled in both regions"))
}
