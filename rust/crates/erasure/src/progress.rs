//! Erase-job progress records in their own sealed family (`KeyFamily::EraseProgress`).
//!
//! Every progress fact is a closed, subject-free [`EraseProgress`] value sealed under the issuer's
//! publication keyring at `data/<domain>/erase-progress/<issuer>/<position:016x>/<sha256-digest>`.
//! A listing only nominates keys; every read opens, verifies the SHA-256 value digest against the
//! key name, and decodes the canonical CBOR body. Any malformed key, opening error, digest mismatch,
//! or decode failure aborts the pass.

use rtdb_unit_store::unit_store::UnitStore;
use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use {rtdb_keys::names::KeyringId, rtdb_keys::names::LineageId};
use rtdb_fold_persisted::ledger::erase_ledger::{self, OwnerFence, PurgeMark};
use rtdb_index::generation::RouterRetirement;
use rtdb_index::kept_total::KeptTotalIdentity;
use rtdb_store::ObjectRead;
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::{coord::Version, id::Iid};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

/// A closed, subject-free progress fact recorded by the erase or audit pass.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum EraseProgress {
    /// The erase pass covered `db` through its published root at `through`.
    Covered { db: [u8; 16], through: u64 },
    /// The audit pass read the object named by its SHA-256 digest `object` clean.
    Audited { object: String },
    /// Punctures for this erase landed without a keeper witness to judge them.
    Landed { landing: String },
    /// A later pass's keeper witness judged the earlier unjudged landing `landing`.
    Judged { landing: String },
    /// The pass named `pass` patched `patched` files, punctured `punctured` objects and `sketch_pages` sketch pages of
    /// an erased table, recorded once its swaps landed and whatever its audit then found. Each pass records its own
    /// work under its own name, so the passes of an erase split across attempts add up.
    /// `index_sections` counts the index sections it rewrote without the erased versions' entries; a record written
    /// before sections were rewritten counts none.
    Swept { pass: [u8; 16], patched: u64, punctured: u64, sketch_pages: u64, #[serde(default)] index_sections: u64 },
    /// A pass whose audit passed settled the erase's store surfaces by `at_micros`, the upper bound of a
    /// keeper-witnessed time read after the audit; `None` where no witness answered.
    Settled {
        at_micros: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        family_mask_digest: Option<[u8; 32]>,
    },
    /// A pass is about to puncture leaves of the keyring `keyring` of the fork family `lineage`: recorded and
    /// published before its swap, so a pass that fails after the serving region took the swap and before the recovery
    /// region did still names the keyring.
    Keyring { lineage: [u8; 16], keyring: [u8; 16] },
    /// A pass found the recovery region's copy of every keyring the erase recorded, the set whose
    /// [`EraseEvidence::keyrings_digest`] is `keyrings`, holding what the serving region's copy holds.
    RecoveryInStep { keyrings: [u8; 32] },
    /// The place owner confirmed a router's retirement after replacing its sections and purging its model.
    RouterRetired(RouterRetirement),
    /// The place owner confirmed a payload-free summary carry through the erase.
    KeptTotal(KeptTotalIdentity),
    /// An owner database fenced its writes and flush against the committed family mask after applying the erase (SHARD-v2
    /// R52, R53), recorded by the owner's own writer, wherever it runs.
    OwnerFenced(OwnerFence),
    /// The pass named `pass` claims the rewrite of `owners`, the databases of the erase's family window (every member's newest
    /// root and the complete owner inventory its durable placements name) whose live files may hold one of the erase's units,
    /// recorded and published before its first rewrite (SHARD-v2 R53). `clear` names the databases of the window whose live
    /// files the pass found to hold none (the Bloom filter, then the exact set), and `retired` the databases of the window that
    /// hold no live root any more, retired owner databases and disposed members, which only a settled disposal discharges.
    /// `staged` names the databases of the window whose staging still holds one of the units: a staged part that carries one,
    /// or a protected payload no staging root holds whose key custody is not yet retired in both regions (SHARD-v2 R53, R37);
    /// this claim discharges none of them.
    /// The pass's `Swept` record names the same `pass`, so the work it did is attributed to the owners it claimed, and a claim
    /// without one is a rewrite that did not finish. A claim recorded before the window was read names `owners` alone.
    RewriteClaimed {
        pass: [u8; 16],
        owners: BTreeSet<[u8; 16]>,
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        clear: BTreeSet<[u8; 16]>,
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        retired: BTreeSet<[u8; 16]>,
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        staged: BTreeSet<[u8; 16]>,
        /// The databases of `owners` whose rewrite counts only once a durable root of theirs records it (R60 RE5(a), N > 1
        /// only): the placed owners of the window, home and each shard stream's database, whose loss successor would
        /// otherwise inherit a root from before the rewrite. Empty for a window of no placed database, so such a claim encodes
        /// as it did.
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        checkpointed: BTreeSet<[u8; 16]>,
    },
    /// The database `db` of the erase's family window holds no live root, and its settled disposal, judged past its regional key
    /// leases by keeper time, ended its log at `end` (SHARD-v2 R53): every file it held is gone, which discharges it in the
    /// purge receipt.
    Disposed { db: [u8; 16], end: u64 },
    /// The owner database logged, at a version of its own stream, the K11 completion of a pass whose claim named it among
    /// `checkpointed` (R60 RE5(a)): recorded by the owner's own writer once its head holds the purge frontier.
    PurgeLogged(PurgeMark),
    /// A durable root of the owner database records a purge frontier at or above the logged completion for every unit the
    /// erase closes (R60 RE5(a)): recorded by the erase job, which read that root. Only then does the claim discharge the
    /// owner in the purge receipt.
    PurgeCheckpointed(PurgeMark),
}

/// The newest K11 completion of an erase at one owner database, as the erase's progress records hold it (R60 RE5(b)): the
/// version of the owner's stream it was logged at, or a completed rewrite the owner has not logged, which no root records,
/// and so newer than every root.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Completion {
    /// The owner logged the completion at this version of its own stream.
    Logged(u64),
    /// A completed rewrite claim named the owner holding, and no log of it is recorded.
    Unlogged,
}

/// What the erase job recorded for one erase, read from its progress records at once.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EraseEvidence {
    /// The newest root through which each database was covered.
    pub covered: BTreeMap<Uuid, u64>,
    /// The digest names of the objects the audit read clean.
    pub audited: BTreeSet<String>,
    /// The files patched, objects punctured and sketch pages punctured, summed over every pass that recorded its work.
    pub patched: u64,
    pub punctured: u64,
    pub sketch_pages: u64,
    /// The index sections rewritten, summed over every pass.
    pub index_sections: u64,
    /// The latest keeper-witnessed time by which a pass whose audit passed settled the erase, where one was witnessed.
    pub settled: Option<i64>,
    /// Committed family masks under which the retained-object audit passed.
    pub audited_masks: BTreeSet<[u8; 32]>,
    /// The puncture landings recorded without a keeper witness, and those a later witness judged.
    pub landed: BTreeSet<String>,
    pub judged: BTreeSet<String>,
    /// Every keyring a pass of the erase punctured or was about to: the key-home objects with a copy in each region.
    pub keyrings: BTreeSet<KeyringId>,
    /// The keyring sets, by [`Self::keyrings_digest`], whose recovery-region copies a pass found in step.
    pub recovery_in_step: BTreeSet<[u8; 32]>,
    /// Router retirements committed by the place owners and witnessed after their physical purge.
    pub router_retirements: BTreeSet<RouterRetirement>,
    /// Projection identities for which the erase retained a summary contribution.
    pub kept_totals: BTreeSet<KeptTotalIdentity>,
    /// The owner databases that fenced their writes and flush against the committed family mask.
    pub owner_fences: BTreeSet<OwnerFence>,
    /// The owners each pass claimed to rewrite, by the pass.
    pub rewrite_claims: BTreeMap<[u8; 16], BTreeSet<[u8; 16]>>,
    /// The databases of the family window each pass's claim found to hold none of the erase's units in their live files, by
    /// the pass.
    pub rewrite_clear: BTreeMap<[u8; 16], BTreeSet<[u8; 16]>>,
    /// The databases of the family window each pass's claim found whose staging still holds one of the erase's units, by the
    /// pass.
    pub rewrite_staged: BTreeMap<[u8; 16], BTreeSet<[u8; 16]>>,
    /// The databases of the family window some claim found to hold no live root, which only a settled disposal discharges.
    pub rewrite_retired: BTreeSet<[u8; 16]>,
    /// The databases of the family window whose settled disposal a pass recorded, with the end of each one's log.
    pub disposed: BTreeMap<[u8; 16], u64>,
    /// The work each pass recorded, by the pass: patched, punctured, sketch pages and index sections.
    pub swept_by_pass: BTreeMap<[u8; 16], RewriteWork>,
    /// The databases each pass's claim named whose rewrite counts only once a durable root of theirs records it, by the pass
    /// (R60 RE5(a)).
    pub rewrite_checkpointed: BTreeMap<[u8; 16], BTreeSet<[u8; 16]>>,
    /// The K11 completions the owners logged (R60 RE5(a)).
    pub purge_logged: BTreeSet<PurgeMark>,
    /// The logged completions a durable root of their owner records (R60 RE5(a)).
    pub purge_checkpointed: BTreeSet<PurgeMark>,
}

/// The work one pass recorded for an erase.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RewriteWork {
    pub patched: u64,
    pub punctured: u64,
    pub sketch_pages: u64,
    pub index_sections: u64,
}

impl RewriteWork {
    pub(crate) fn add(self, other: Self) -> Self {
        Self {
            patched: self.patched.saturating_add(other.patched), punctured: self.punctured.saturating_add(other.punctured),
            sketch_pages: self.sketch_pages.saturating_add(other.sketch_pages), index_sections: self.index_sections.saturating_add(other.index_sections),
        }
    }
}

impl EraseEvidence {
    /// The retirement facts for every model the erase named, from every database of `members`, the issuer and each shard
    /// database its ledger entry names (SHARD-v2 ix-routers): a shard that ever held a place keeps the copy it held, so
    /// the purge of the router surface settles only once each of them retired the model after the erase. `None` while a
    /// member has not.
    pub fn retired_routers(
        &self, members: &BTreeSet<[u8; 16]>, erased_at: Version, models: impl IntoIterator<Item = Iid>,
    ) -> Option<BTreeSet<RouterRetirement>> {
        models.into_iter().flat_map(|model| members.iter().map(move |member| (*member, model))).map(|(member, model)| {
            self.router_retirements.iter().find(|retirement| {
                retirement.database == member && retirement.model == model && retirement.retired_at > erased_at
            }).copied()
        }).collect()
    }

    /// The carry confirmations of every database of `shards`, the shard stream databases the erase's ledger entry names, for
    /// each total the erase kept (`carried`, as the entry records them for the issuer) (SHARD-v2 ix-guard, R28): a shard
    /// holds the payload-free counts of the places it owns, so the purge of the carry settles only once each shard database
    /// confirmed every kept total under its own name. `None` while a shard has not. With no shard, as at N = 1, the
    /// issuer's entry alone settles it.
    pub fn confirmed_kept_totals(
        &self, shards: &BTreeSet<[u8; 16]>, carried: &BTreeSet<KeptTotalIdentity>,
    ) -> Option<BTreeSet<KeptTotalIdentity>> {
        carried.iter().flat_map(|total| shards.iter().map(move |shard| KeptTotalIdentity { database: *shard, ..total.clone() }))
            .map(|owed| self.kept_totals.get(&owed).cloned()).collect()
    }

    /// The fence witnesses of every database of `members` for the erase at `erased_at` (SHARD-v2 R52, R53), `None` while an
    /// owner has not recorded its own: the purge of the owners' storage waits for each to hold the committed mask.
    pub fn fenced_owners(&self, members: &BTreeSet<[u8; 16]>, erased_at: Version) -> Option<BTreeSet<OwnerFence>> {
        members.iter().map(|database| {
            let fence = OwnerFence { database: *database, erased_at: erased_at.0 };
            self.owner_fences.contains(&fence).then_some(fence)
        }).collect()
    }

    /// Every owner database some pass claimed to rewrite (SHARD-v2 R53): what a retry or an owner change cannot lose.
    pub fn claimed_owners(&self) -> BTreeSet<[u8; 16]> {
        self.rewrite_claims.values().flatten().copied().collect()
    }

    /// The claimed passes that recorded no work: a rewrite a failed pass began and did not finish, which the next pass
    /// claims anew (SHARD-v2 R53).
    pub fn unfinished_rewrites(&self) -> BTreeSet<[u8; 16]> {
        self.rewrite_claims.keys().filter(|pass| !self.swept_by_pass.contains_key(*pass)).copied().collect()
    }

    /// The work attributed to each exact set of claimed owners (SHARD-v2 R53): every pass's record is summed under the owners
    /// its own claim named, so a retry, or an owner that left placement since, never moves work to another owner. A record
    /// whose pass claimed nothing is attributed to no one.
    pub fn attributed_work(&self) -> BTreeMap<BTreeSet<[u8; 16]>, RewriteWork> {
        let mut attributed: BTreeMap<BTreeSet<[u8; 16]>, RewriteWork> = BTreeMap::new();
        for (pass, work) in &self.swept_by_pass {
            if let Some(owners) = self.rewrite_claims.get(pass) {
                let total = attributed.entry(owners.clone()).or_default();
                *total = total.add(*work);
            }
        }
        attributed
    }

    /// Whether the claim of `pass` named `database` among those whose rewrite counts only once a durable root of theirs
    /// records it (R60 RE5(a)).
    pub fn awaits_checkpoint(&self, pass: &[u8; 16], database: &[u8; 16]) -> bool {
        self.rewrite_checkpointed.get(pass).is_some_and(|databases| databases.contains(database))
    }

    /// Whether a durable root of `database` records the completion of `pass` it logged (R60 RE5(a)).
    pub fn checkpointed(&self, pass: &[u8; 16], database: &[u8; 16]) -> bool {
        self.purge_checkpointed.iter().any(|mark| mark.pass == *pass && mark.database == *database)
    }

    /// The completed passes `database` still owes a log of (R60 RE5(a)): each whose claim named it holding and among those
    /// that await a checkpoint, whose work record landed, and whose completion the owner has not logged. What the owner's
    /// writer logs, once each.
    pub fn owed_purge_logs(&self, database: &[u8; 16]) -> BTreeSet<[u8; 16]> {
        self.rewrite_claims.iter()
            .filter(|(pass, owners)| owners.contains(database) && self.swept_by_pass.contains_key(*pass) && self.awaits_checkpoint(pass, database))
            .filter(|(pass, _)| !self.purge_logged.iter().any(|mark| mark.pass == **pass && mark.database == *database))
            .map(|(pass, _)| *pass)
            .collect()
    }

    /// Whether `database`, a placed owner, is still owed by this erase's records a log or a rooted log of its K11 rewrite (R60
    /// RE5(a)): no completed claim found it clear, none rewrote it with a rewrite that awaits no checkpoint or that a durable
    /// root of it is witnessed to record, and it is neither retired nor disposed. What keeps the owner's follow-up armed while
    /// a pass has yet to complete, the owner to log, or its root to be witnessed.
    pub fn purge_log_owed(&self, database: &[u8; 16]) -> bool {
        let completed = |pass: &[u8; 16]| self.swept_by_pass.contains_key(pass);
        let discharged = self.disposed.contains_key(database) || self.rewrite_retired.contains(database)
            || self.rewrite_clear.iter().any(|(pass, clear)| completed(pass) && clear.contains(database))
            || self.rewrite_claims.iter().any(|(pass, owners)| completed(pass) && owners.contains(database)
                && (!self.awaits_checkpoint(pass, database) || self.checkpointed(pass, database)));
        !discharged
    }

    /// The logged completions no durable root is recorded to cover yet (R60 RE5(a)): what the erase job checks each owner's
    /// newest root against.
    pub fn uncheckpointed_logs(&self) -> impl Iterator<Item = &PurgeMark> + '_ {
        self.purge_logged.iter().filter(|mark| !self.checkpointed(&mark.pass, &mark.database))
    }

    /// The newest K11 completion of this erase at `database` (R60 RE5(b)): over every pass whose claim named it holding and
    /// whose work record landed, the newest version it logged one at, or [`Completion::Unlogged`] where any such pass is not
    /// logged; `None` where no pass rewrote it. A claim that found it clear rewrote nothing, so is no completion. Never
    /// read from the erase's ledger position.
    pub fn completion(&self, database: &[u8; 16]) -> Option<Completion> {
        self.rewrite_claims.iter()
            .filter(|(pass, owners)| owners.contains(database) && self.swept_by_pass.contains_key(*pass))
            .map(|(pass, _)| self.purge_logged.iter().filter(|mark| mark.pass == *pass && mark.database == *database)
                .map(|mark| Completion::Logged(mark.at)).max().unwrap_or(Completion::Unlogged))
            .max()
    }

    /// Whether every landing recorded without a witness was judged since.
    pub fn landings_judged(&self) -> bool {
        self.landed.is_subset(&self.judged)
    }

    /// The SHA-256 digest of [`Self::keyrings`], in order: what a pass confirms the recovery region holds.
    pub fn keyrings_digest(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"rtdb.erase.keyrings.v1");
        hash.update((self.keyrings.len() as u64).to_be_bytes());
        for ring in &self.keyrings {
            hash.update(ring.lineage.0);
            hash.update(ring.keyring);
        }
        hash.finalize().into()
    }

    /// Whether the recovery region holds no copy of a key the erase punctured: it punctured none, or a pass found the
    /// recovery copy of every keyring recorded so far in step. A keyring a later pass records reopens it until a pass
    /// confirms the larger set.
    pub fn recovery_settled(&self) -> bool {
        self.keyrings.is_empty() || self.recovery_in_step.contains(&self.keyrings_digest())
    }
}

fn fault(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::ERASE_PROGRESS, message.to_string())
}

fn hex_bytes(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn unhex_32(text: &str, key: &ObjectKey) -> Result<[u8; 32]> {
    if text.len() != 64 {
        return Err(fault(format!("Erase-progress key {} has a malformed value digest", key.as_str())));
    }
    let mut out = [0u8; 32];
    for (index, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * index..2 * index + 2], 16)
            .map_err(|_| fault(format!("Erase-progress key {} has a non-hex value digest", key.as_str())))?;
    }
    Ok(out)
}

fn canonical_bytes(value: &EraseProgress) -> Result<(Vec<u8>, [u8; 32])> {
    let mut bytes = Vec::new();
    ciborium::into_writer(value, &mut bytes).map_err(fault)?;
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    Ok((bytes, digest))
}

/// The digest name an audited object is recorded under, so no progress value carries a raw key.
pub fn audited_name(object: &ObjectKey) -> String {
    hex_bytes(&Sha256::digest(object.as_str().as_bytes()))
}

/// Passive reader and writer of the sealed `KeyFamily::EraseProgress` family.
#[derive(Clone, Copy)]
pub struct EraseProgressRecords<'a> {
    store: &'a UnitStore,
    domain: &'a str,
}

impl<'a> EraseProgressRecords<'a> {
    pub fn new(store: &'a UnitStore, domain: &'a str) -> Self {
        Self { store, domain }
    }

    /// The whole-issuer prefix swept by the disposer before key destruction.
    pub fn issuer_prefix(domain: &str, issuer: Uuid) -> String {
        format!("data/{domain}/erase-progress/{}", issuer.simple())
    }

    /// Every prefix `issuer`'s erase ledger and erase progress live under in `domain`, swept by disposal once no
    /// descendant reads it.
    pub(crate) fn disposal_prefixes(domain: &str, issuer: Uuid) -> Vec<String> {
        let mut prefixes = Vec::from(erase_ledger::prefixes(domain, issuer));
        prefixes.push(Self::issuer_prefix(domain, issuer));
        prefixes
    }

    fn position_prefix(&self, issuer: Uuid, position: u64) -> String {
        format!("{}/{position:016x}", Self::issuer_prefix(self.domain, issuer))
    }

    fn record_key(&self, issuer: Uuid, position: u64, digest: &[u8; 32]) -> Result<ObjectKey> {
        Ok(ObjectKey::new(format!("{}/{}", self.position_prefix(issuer, position), hex_bytes(digest)))?)
    }

    /// Writes `value` create-only under its canonical SHA-256 value-digest name.
    pub async fn write(&self, issuer: Uuid, position: u64, value: &EraseProgress) -> Result<()> {
        require_base_progress(value)?;
        let (bytes, digest) = canonical_bytes(value)?;
        let key = self.record_key(issuer, position, &digest)?;
        match erase_ledger::put_unit(self.store, key, Bytes::from(bytes)).await {
            Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Reads and verifies every progress record for `issuer`'s erase at `position`.
    /// Lists only to nominate; every listed key is parsed strictly, opened, digest-checked against
    /// its key name, and decoded. Any malformed key, opening error, digest mismatch, or decode
    /// error aborts the call.
    pub async fn read_all(&self, issuer: Uuid, position: u64) -> Result<Vec<EraseProgress>> {
        let prefix = self.position_prefix(issuer, position);
        let mut records = Vec::new();
        for object in self.store.list(Some(&ObjectKey::new(prefix.clone())?)).await? {
            let expected_digest = parse_progress_digest(&prefix, &object.key)?;
            let bytes = self.store.read_object(&object.key, ObjectRead::Whole).await?;
            records.push(verify_and_decode(&object.key, expected_digest, &bytes)?);
        }
        Ok(records)
    }

    /// The newest root through which the erase job covered each database for `(issuer, position)`,
    /// built strictly from opened and verified [`EraseProgress::Covered`] units.
    pub async fn covered(&self, issuer: Uuid, position: u64) -> Result<BTreeMap<Uuid, u64>> {
        let mut out: BTreeMap<Uuid, u64> = BTreeMap::new();
        for record in self.read_all(issuer, position).await? {
            if let EraseProgress::Covered { db, through } = record {
                let entry = out.entry(Uuid::from_bytes(db)).or_default();
                *entry = (*entry).max(through);
            }
        }
        Ok(out)
    }

    /// Every fact the erase job recorded for `(issuer, position)`, from one verified read.
    pub async fn evidence(&self, issuer: Uuid, position: u64) -> Result<EraseEvidence> {
        let mut out = EraseEvidence::default();
        for record in self.read_all(issuer, position).await? {
            match record {
                EraseProgress::Covered { db, through } => {
                    let entry = out.covered.entry(Uuid::from_bytes(db)).or_default();
                    *entry = (*entry).max(through);
                }
                EraseProgress::Audited { object } => { out.audited.insert(object); }
                EraseProgress::Landed { landing } => { out.landed.insert(landing); }
                EraseProgress::Judged { landing } => { out.judged.insert(landing); }
                EraseProgress::Swept { pass, patched, punctured, sketch_pages, index_sections } => {
                    let work = RewriteWork { patched, punctured, sketch_pages, index_sections };
                    let by_pass = out.swept_by_pass.entry(pass).or_default();
                    *by_pass = by_pass.add(work);
                    out.index_sections = out.index_sections.saturating_add(index_sections);
                    // Each pass names its own record, and a pass that writes it again writes the same unit, so every
                    // record read is one pass's distinct work.
                    out.patched = out.patched.saturating_add(patched);
                    out.punctured = out.punctured.saturating_add(punctured);
                    out.sketch_pages = out.sketch_pages.saturating_add(sketch_pages);
                }
                EraseProgress::Settled { at_micros, family_mask_digest } => {
                    out.settled = out.settled.max(at_micros);
                    out.audited_masks.extend(family_mask_digest);
                }
                EraseProgress::Keyring { lineage, keyring } => { out.keyrings.insert(KeyringId { lineage: LineageId(lineage), keyring }); }
                EraseProgress::RecoveryInStep { keyrings } => { out.recovery_in_step.insert(keyrings); }
                EraseProgress::RouterRetired(retirement) => { out.router_retirements.insert(retirement); }
                EraseProgress::KeptTotal(total) => { out.kept_totals.insert(total); }
                EraseProgress::OwnerFenced(fence) => { out.owner_fences.insert(fence); }
                EraseProgress::RewriteClaimed { pass, owners, clear, retired, staged, checkpointed } => {
                    out.rewrite_claims.entry(pass).or_default().extend(owners);
                    out.rewrite_clear.entry(pass).or_default().extend(clear);
                    out.rewrite_retired.extend(retired);
                    if !staged.is_empty() { out.rewrite_staged.entry(pass).or_default().extend(staged); }
                    if !checkpointed.is_empty() { out.rewrite_checkpointed.entry(pass).or_default().extend(checkpointed); }
                }
                EraseProgress::Disposed { db, end } => { out.disposed.insert(db, end); }
                EraseProgress::PurgeLogged(mark) => { out.purge_logged.insert(mark); }
                EraseProgress::PurgeCheckpointed(mark) => { out.purge_checkpointed.insert(mark); }
            }
        }
        Ok(out)
    }

    /// Every object digest the audit of `(issuer, position)` read clean, built strictly from opened
    /// and verified [`EraseProgress::Audited`] units.
    pub async fn audited(&self, issuer: Uuid, position: u64) -> Result<BTreeSet<String>> {
        let mut out = BTreeSet::new();
        for record in self.read_all(issuer, position).await? {
            if let EraseProgress::Audited { object } = record {
                out.insert(object);
            }
        }
        Ok(out)
    }

    /// Direct point-read check whether `object_digest` has an opened, digest-verified
    /// [`EraseProgress::Audited`] unit for `(issuer, position)`.
    pub async fn is_audited(&self, issuer: Uuid, position: u64, object_digest: &str) -> Result<bool> {
        let expected = EraseProgress::Audited { object: object_digest.to_owned() };
        let (_, digest) = canonical_bytes(&expected)?;
        let key = self.record_key(issuer, position, &digest)?;
        match self.store.read_object(&key, ObjectRead::Whole).await {
            Ok(bytes) => {
                let decoded = verify_and_decode(&key, digest, &bytes)?;
                if decoded != expected {
                    return Err(fault(format!("Erase-progress unit {} decoded to an unexpected value", key.as_str())));
                }
                Ok(true)
            }
            Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    /// The landings of punctures for `(issuer, position)` that no witness has judged yet, built
    /// strictly from opened [`EraseProgress::Landed`] minus [`EraseProgress::Judged`] units.
    pub async fn unjudged(&self, issuer: Uuid, position: u64) -> Result<Vec<String>> {
        let mut landed = BTreeSet::new();
        let mut judged = BTreeSet::new();
        for record in self.read_all(issuer, position).await? {
            match record {
                EraseProgress::Landed { landing } => { landed.insert(landing); }
                EraseProgress::Judged { landing } => { judged.insert(landing); }
                EraseProgress::Covered { .. } | EraseProgress::Audited { .. } | EraseProgress::Swept { .. }
                | EraseProgress::Settled { .. } | EraseProgress::Keyring { .. } | EraseProgress::RecoveryInStep { .. }
                | EraseProgress::RouterRetired(_)
                | EraseProgress::KeptTotal(_) | EraseProgress::OwnerFenced(_) | EraseProgress::RewriteClaimed { .. }
                | EraseProgress::Disposed { .. } | EraseProgress::PurgeLogged(_) | EraseProgress::PurgeCheckpointed(_) => {}
            }
        }
        Ok(landed.difference(&judged).cloned().collect())
    }
}

fn parse_progress_digest(prefix: &str, key: &ObjectKey) -> Result<[u8; 32]> {
    let Some(tail) = key.as_str().strip_prefix(prefix).and_then(|rest| rest.strip_prefix('/')) else {
        return Err(fault(format!("Unexpected erase-progress key {}", key.as_str())));
    };
    if tail.contains('/') {
        return Err(fault(format!("Unexpected extra segment in erase-progress key {}", key.as_str())));
    }
    unhex_32(tail, key)
}

fn verify_and_decode(key: &ObjectKey, expected_digest: [u8; 32], bytes: &[u8]) -> Result<EraseProgress> {
    let actual: [u8; 32] = Sha256::digest(bytes).into();
    if actual != expected_digest {
        return Err(fault(format!("Erase-progress unit {} digest does not match its value", key.as_str())));
    }
    let record = ciborium::from_reader(bytes).map_err(fault)?;
    require_base_progress(&record)?;
    Ok(record)
}

fn require_base_progress(record: &EraseProgress) -> Result<()> {
    match record {
        EraseProgress::PurgeLogged(_) | EraseProgress::PurgeCheckpointed(_) =>
            Err(rtdb_history::frame_header::extension_unsupported()),
        EraseProgress::RewriteClaimed { checkpointed, .. } if !checkpointed.is_empty() =>
            Err(rtdb_history::frame_header::extension_unsupported()),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_keys::names::LineageId;
    use rtdb_unit_store::{keyrings::PublicationKeys, publication::UploadTag, unit_store::UnitStore};

    use super::*;

    /// The provider leaf under a unit store opened at the storage root.
    struct Raw(Arc<rtdb_blob::memory::MemoryBlobStore>);

    impl Raw {
        fn at(key: &ObjectKey) -> ObjectKey { ObjectKey::new(rtdb_blob::UNIT_SPACE_PREFIX).unwrap().join(key).unwrap() }

        async fn read(&self, key: &ObjectKey) -> Bytes {
            use rtdb_blob::BlobStore as _;
            self.0.read(&Self::at(key), None, &rtdb_blob::ReadContext::foreground()).await.unwrap()
        }

        /// Plants `bytes` at the unit `key` past the unit store's sealing.
        async fn plant(&self, key: &ObjectKey, bytes: Bytes) {
            use rtdb_blob::BlobStore as _;
            assert!(matches!(self.0.create(&Self::at(key), bytes).await.unwrap(), rtdb_blob::CreateOutcome::Created(_)));
        }
    }

    async fn sealed_store() -> (Raw, Arc<UnitStore>) {
        let blob = rtdb_blob::memory::MemoryBlobStore::new("ns-erase-progress");
        let (opened, _) = blob.open_with_retirement(&rtdb_blob::StorageRoot::root()).unwrap();
        let keyrings = rtdb_keys::memory::memory_keyrings(Arc::new(rtdb_keys::memory::ManualLeaseClock::default())).await.unwrap();
        let (units, _) = UnitStore::open_provider(opened, keyrings, rtdb_unit_store::unit_store::PlaintextTier::Off).unwrap();
        (Raw(blob), Arc::new(units))
    }

    async fn sealing_handle(
        units: &Arc<UnitStore>,
        issuer: Uuid,
    ) -> (Arc<PublicationKeys>, Arc<UnitStore>) {
        let keys = Arc::new(PublicationKeys::new(Arc::clone(units.keys()), LineageId(*issuer.as_bytes())));
        let uploads = UploadTag::erase_job(Arc::clone(units) as Arc<UnitStore>, issuer, 0);
        let sealing = units.sealing(Arc::clone(&keys), uploads);
        (keys, sealing)
    }

    #[test]
    fn a_router_surface_requires_a_retirement_from_the_owner_after_the_erase_for_every_model() {
        let owner = [1; 16];
        let left = Iid([3; 16]);
        let right = Iid([4; 16]);
        let good_left = RouterRetirement { database: owner, model: left, retired_at: Version(21) };
        let good_right = RouterRetirement { database: owner, model: right, retired_at: Version(24) };
        let mut evidence = EraseEvidence {
            router_retirements: BTreeSet::from([
                good_left,
                RouterRetirement { database: [2; 16], ..good_right },
                RouterRetirement { retired_at: Version(20), ..good_right },
            ]),
            ..Default::default()
        };
        let settled = |evidence: &EraseEvidence| evidence.retired_routers(&BTreeSet::from([owner]), Version(20), [left, right]);
        assert_eq!(settled(&evidence), None);
        evidence.router_retirements.insert(good_right);
        assert_eq!(settled(&evidence), Some(BTreeSet::from([good_left, good_right])));
    }

    #[test]
    fn a_purge_waits_for_the_retirement_of_every_shard_database_that_held_the_model() {
        let (issuer, first, second) = ([1; 16], [2; 16], [3; 16]);
        let model = Iid([5; 16]);
        let retired = |database| RouterRetirement { database, model, retired_at: Version(30) };
        let members = BTreeSet::from([issuer, first, second]);
        let mut evidence = EraseEvidence { router_retirements: BTreeSet::from([retired(issuer), retired(first)]), ..Default::default() };
        assert_eq!(evidence.retired_routers(&members, Version(20), [model]), None, "a shard that has not reported holds the purge");
        evidence.router_retirements.insert(RouterRetirement { retired_at: Version(19), ..retired(second) });
        assert_eq!(evidence.retired_routers(&members, Version(20), [model]), None, "a retirement before the erase is no evidence");
        evidence.router_retirements.insert(retired(second));
        assert_eq!(
            evidence.retired_routers(&members, Version(20), [model]),
            Some(BTreeSet::from([retired(issuer), retired(first), retired(second)])),
        );
        assert_eq!(evidence.retired_routers(&BTreeSet::from([issuer]), Version(20), [model]), Some(BTreeSet::from([retired(issuer)])),
            "a database of one shard settles on its own retirement, as before");
    }

    /// SHARD-v2 ix-guard (R28): each owner shard database confirms the totals the erase kept under its own name; the purge
    /// waits for every one and lists them all.
    #[test]
    fn a_purge_waits_for_every_shard_database_to_confirm_the_totals_the_erase_kept() {
        let (issuer, first, second) = ([1; 16], [2; 16], [3; 16]);
        let total = |database| KeptTotalIdentity {
            database, table: rtdb_value::id::TableRef::new("app", "events"), index: "total".into(), generation: 2, projection: [4; 32],
        };
        let carried = BTreeSet::from([total(issuer)]);
        let shards = BTreeSet::from([first, second]);
        let mut evidence = EraseEvidence { kept_totals: BTreeSet::from([total(first)]), ..Default::default() };
        assert_eq!(evidence.confirmed_kept_totals(&shards, &carried), None, "a shard that has not confirmed holds the purge");
        evidence.kept_totals.insert(KeptTotalIdentity { generation: 1, ..total(second) });
        assert_eq!(evidence.confirmed_kept_totals(&shards, &carried), None, "a confirmation of another generation is no evidence");
        evidence.kept_totals.insert(total(second));
        assert_eq!(evidence.confirmed_kept_totals(&shards, &carried), Some(BTreeSet::from([total(first), total(second)])));
        assert_eq!(evidence.confirmed_kept_totals(&BTreeSet::new(), &carried), Some(BTreeSet::new()),
            "a database of one shard settles on the issuer's own entry, as before");
        assert_eq!(evidence.confirmed_kept_totals(&shards, &BTreeSet::new()), Some(BTreeSet::new()), "an erase that kept no total owes none");
    }

    #[test]
    fn the_recovery_region_settles_only_once_a_pass_confirms_every_keyring_recorded() {
        let ring = |byte: u8| KeyringId { lineage: LineageId([byte; 16]), keyring: [byte; 16] };
        let mut evidence = EraseEvidence::default();
        assert!(evidence.recovery_settled(), "an erase that punctured nothing holds no regional copy");

        evidence.keyrings.insert(ring(1));
        assert!(!evidence.recovery_settled(), "a punctured keyring's recovery copy is owed");
        evidence.recovery_in_step.insert(evidence.keyrings_digest());
        assert!(evidence.recovery_settled());

        evidence.keyrings.insert(ring(2));
        assert!(!evidence.recovery_settled(), "a keyring a later pass records reopens the recovery region");
        evidence.recovery_in_step.insert(evidence.keyrings_digest());
        assert!(evidence.recovery_settled());
    }

    #[test]
    fn disposal_sweeps_the_erase_ledger_and_erase_progress_prefixes_only() {
        let issuer = Uuid::from_u128(1);
        let mut expected = Vec::from(erase_ledger::prefixes("test", issuer));
        expected.push(EraseProgressRecords::issuer_prefix("test", issuer));
        assert_eq!(EraseProgressRecords::disposal_prefixes("test", issuer), expected);
    }

    #[tokio::test]
    async fn a_kept_total_progress_record_round_trips_by_erase_and_owner() {
        let (_raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(5);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let total = KeptTotalIdentity {
            database: *Uuid::from_u128(6).as_bytes(), table: rtdb_value::id::TableRef::new("app", "events"),
            index: "total".into(), generation: 2, projection: [3; 32],
        };
        let progress = EraseProgressRecords::new(sealing.as_ref(), "test");
        progress.write(issuer, 9, &EraseProgress::KeptTotal(total.clone())).await.unwrap();
        keys.publish().await.unwrap();
        let read = EraseProgressRecords::new(units.as_ref(), "test");
        assert_eq!(read.evidence(issuer, 9).await.unwrap().kept_totals, BTreeSet::from([total]));
        assert!(read.evidence(issuer, 10).await.unwrap().kept_totals.is_empty());
    }

    /// SHARD-v2 R52, R53 (unrun): an owner's mask-fence witness is keyed by the erase and its database, so a purge waits for each
    /// owner's own; a pass's rewrite claim names its owners, and its work record, under the same pass, is attributed to exactly
    /// them, whatever a retry or a later pass claimed, while a claim with no work record is an unfinished rewrite.
    #[tokio::test]
    async fn an_owner_fence_is_witnessed_per_database_and_a_rewrite_claim_attributes_its_pass_work_to_the_owners_it_named() {
        let (_raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(5);
        let (one, two) = ([1; 16], [2; 16]);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let progress = EraseProgressRecords::new(sealing.as_ref(), "test");
        let swept = |pass: [u8; 16], patched| EraseProgress::Swept { pass, patched, punctured: 0, sketch_pages: 0, index_sections: 0 };
        progress.write(issuer, 9, &EraseProgress::OwnerFenced(OwnerFence { database: one, erased_at: 9 })).await.unwrap();
        progress.write(issuer, 9, &EraseProgress::RewriteClaimed { pass: [7; 16], owners: BTreeSet::from([one, two]), clear: BTreeSet::new(), retired: BTreeSet::new(), staged: BTreeSet::new(), checkpointed: BTreeSet::new() }).await.unwrap();
        progress.write(issuer, 9, &swept([7; 16], 3)).await.unwrap();
        progress.write(issuer, 9, &EraseProgress::RewriteClaimed { pass: [8; 16], owners: BTreeSet::from([one]), clear: BTreeSet::new(), retired: BTreeSet::new(), staged: BTreeSet::new(), checkpointed: BTreeSet::new() }).await.unwrap();
        progress.write(issuer, 9, &swept([6; 16], 100)).await.unwrap();
        keys.publish().await.unwrap();

        let evidence = EraseProgressRecords::new(units.as_ref(), "test").evidence(issuer, 9).await.unwrap();
        let members = BTreeSet::from([one, two]);
        assert_eq!(evidence.fenced_owners(&members, Version(9)), None, "the purge waits for the owner that has not fenced");
        assert_eq!(evidence.fenced_owners(&BTreeSet::from([one]), Version(9)), Some(BTreeSet::from([OwnerFence { database: one, erased_at: 9 }])));
        assert_eq!(evidence.fenced_owners(&BTreeSet::from([one]), Version(10)), None, "a fence is of one erase");
        assert_eq!(evidence.claimed_owners(), members);
        assert_eq!(evidence.unfinished_rewrites(), BTreeSet::from([[8; 16]]), "a claim with no work record is unfinished");
        let attributed = evidence.attributed_work();
        assert_eq!(attributed.len(), 1, "a work record whose pass claimed nothing is attributed to no one");
        assert_eq!(attributed[&members].patched, 3);
    }

    /// SHARD-v2 R53 (unrun): a claim's window, the databases it found clear and those only a disposal discharges, and each
    /// recorded disposal read back as the receipt reads them; a claim recorded before the window was read decodes with an
    /// empty one, and one with an empty window encodes as it did.
    #[tokio::test]
    async fn a_claims_window_and_a_settled_disposal_read_back_and_an_older_claim_decodes_without_a_window() {
        let (_raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(6);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let progress = EraseProgressRecords::new(sealing.as_ref(), "test");
        let claim = EraseProgress::RewriteClaimed {
            pass: [7; 16], owners: BTreeSet::from([[1; 16]]), clear: BTreeSet::from([[2; 16]]), retired: BTreeSet::from([[3; 16]]),
            staged: BTreeSet::from([[2; 16]]), checkpointed: BTreeSet::new(),
        };
        progress.write(issuer, 4, &claim).await.unwrap();
        progress.write(issuer, 4, &EraseProgress::Disposed { db: [3; 16], end: 40 }).await.unwrap();
        keys.publish().await.unwrap();
        let evidence = EraseProgressRecords::new(units.as_ref(), "test").evidence(issuer, 4).await.unwrap();
        assert_eq!(evidence.rewrite_claims, BTreeMap::from([([7; 16], BTreeSet::from([[1; 16]]))]));
        assert_eq!(evidence.rewrite_clear, BTreeMap::from([([7; 16], BTreeSet::from([[2; 16]]))]));
        assert_eq!(evidence.rewrite_retired, BTreeSet::from([[3; 16]]));
        assert_eq!(evidence.rewrite_staged, BTreeMap::from([([7; 16], BTreeSet::from([[2; 16]]))]));
        assert_eq!(evidence.disposed, BTreeMap::from([([3; 16], 40)]));

        #[derive(Serialize)]
        enum Older { RewriteClaimed { pass: [u8; 16], owners: BTreeSet<[u8; 16]> } }
        let older = Older::RewriteClaimed { pass: [8; 16], owners: BTreeSet::from([[1; 16]]) };
        let mut bytes = Vec::new();
        ciborium::into_writer(&older, &mut bytes).unwrap();
        let decoded: EraseProgress = ciborium::from_reader(bytes.as_slice()).unwrap();
        let windowless = EraseProgress::RewriteClaimed { pass: [8; 16], owners: BTreeSet::from([[1; 16]]), clear: BTreeSet::new(), retired: BTreeSet::new(), staged: BTreeSet::new(), checkpointed: BTreeSet::new() };
        assert_eq!(decoded, windowless);
        assert_eq!(canonical_bytes(&windowless).unwrap().0, bytes, "an empty window adds nothing to the record");
    }

    /// R60 RE5(a), RE5(b) (unrun): a completed rewrite of a placed owner is owed the owner's log, then a durable root's
    /// witness; the newest completion at an owner is read from the logs of its completed rewrites, an unlogged one newer than
    /// every root, and a clear verdict or an unfinished rewrite is no completion.
    #[test]
    fn a_placed_owners_completed_rewrite_is_owed_a_log_then_a_checkpoint_and_its_newest_completion_is_read_from_the_logs() {
        let (owner, other) = ([1; 16], [2; 16]);
        let mut evidence = EraseEvidence::default();
        evidence.rewrite_claims.insert([5; 16], BTreeSet::from([owner, other]));
        evidence.rewrite_checkpointed.insert([5; 16], BTreeSet::from([owner]));
        assert!(evidence.owed_purge_logs(&owner).is_empty(), "a rewrite whose work record has not landed is owed nothing");
        assert_eq!(evidence.completion(&owner), None, "an unfinished rewrite is no completion");
        assert!(evidence.purge_log_owed(&owner), "the owner's follow-up waits for a pass to complete");

        evidence.swept_by_pass.insert([5; 16], RewriteWork::default());
        assert!(evidence.purge_log_owed(&owner));
        assert!(!evidence.purge_log_owed(&other), "a rewrite that awaits no checkpoint discharges its owner");
        assert_eq!(evidence.owed_purge_logs(&owner), BTreeSet::from([[5; 16]]));
        assert!(evidence.owed_purge_logs(&other).is_empty(), "an owner that awaits no checkpoint logs nothing");
        assert_eq!(evidence.completion(&owner), Some(Completion::Unlogged));
        assert_eq!(evidence.completion(&other), Some(Completion::Unlogged), "an unplaced owner's rewrite is still a completion");

        let mark = PurgeMark { database: owner, pass: [5; 16], at: 40 };
        evidence.purge_logged.insert(mark);
        assert!(evidence.owed_purge_logs(&owner).is_empty());
        assert_eq!(evidence.completion(&owner), Some(Completion::Logged(40)));
        assert_eq!(evidence.uncheckpointed_logs().copied().collect::<Vec<_>>(), vec![mark]);
        assert!(evidence.purge_log_owed(&owner), "a log no durable root is witnessed to record is still owed");
        evidence.purge_checkpointed.insert(mark);
        assert!(evidence.checkpointed(&[5; 16], &owner));
        assert!(!evidence.purge_log_owed(&owner));
        assert_eq!(evidence.uncheckpointed_logs().count(), 0);

        evidence.rewrite_claims.insert([6; 16], BTreeSet::from([owner]));
        evidence.swept_by_pass.insert([6; 16], RewriteWork::default());
        assert_eq!(evidence.completion(&owner), Some(Completion::Unlogged), "a later rewrite no log records is the newest");

        let mut clear = EraseEvidence::default();
        clear.rewrite_clear.insert([7; 16], BTreeSet::from([owner]));
        clear.swept_by_pass.insert([7; 16], RewriteWork::default());
        assert_eq!(clear.completion(&owner), None, "a clear verdict rewrote nothing");
    }

    /// R60 RE5(a) (unrun): the owner's log, the job's checkpoint witness and a claim's checkpoint set read back as the receipt
    /// reads them.
    #[test]
    fn retained_placed_purge_progress_refuses_under_its_authenticated_address() {
        let mark = PurgeMark { database: [1; 16], pass: [7; 16], at: 40 };
        let records = [
            EraseProgress::RewriteClaimed {
                pass: [7; 16], owners: BTreeSet::from([[1; 16]]), clear: BTreeSet::new(),
                retired: BTreeSet::new(), staged: BTreeSet::new(), checkpointed: BTreeSet::from([[1; 16]]),
            },
            EraseProgress::PurgeLogged(mark),
            EraseProgress::PurgeCheckpointed(mark),
        ];
        for record in records {
            let (bytes, digest) = canonical_bytes(&record).unwrap();
            let key = ObjectKey::new("erase-progress").unwrap();
            assert_eq!(verify_and_decode(&key, digest, &bytes).unwrap_err().code,
                rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED);
        }
    }

    #[tokio::test]
    async fn a_purge_over_a_remote_shard_settles_once_that_shard_recorded_its_own_witness() {
        let (_raw, units) = sealed_store().await;
        let (issuer, remote) = (Uuid::from_u128(5), Uuid::from_u128(6));
        let model = Iid([8; 16]);
        let members = BTreeSet::from([*issuer.as_bytes(), *remote.as_bytes()]);
        let retired = |database: [u8; 16]| RouterRetirement { database, model, retired_at: Version(30) };
        let record = |database: [u8; 16]| {
            let units = Arc::clone(&units);
            async move {
                let (keys, sealing) = sealing_handle(&units, issuer).await;
                EraseProgressRecords::new(sealing.as_ref(), "test")
                    .write(issuer, 9, &EraseProgress::RouterRetired(retired(database))).await.unwrap();
                keys.publish().await.unwrap();
            }
        };
        let reader = EraseProgressRecords::new(units.as_ref(), "test");
        record(*issuer.as_bytes()).await;
        let evidence = reader.evidence(issuer, 9).await.unwrap();
        assert_eq!(evidence.retired_routers(&members, Version(20), [model]), None, "the purge waits for the remote shard");
        record(*remote.as_bytes()).await;
        let evidence = reader.evidence(issuer, 9).await.unwrap();
        assert_eq!(
            evidence.retired_routers(&members, Version(20), [model]),
            Some(BTreeSet::from([retired(*issuer.as_bytes()), retired(*remote.as_bytes())])),
            "the witness the remote node recorded settles it, with nothing sent over the shard protocol",
        );
    }

    #[tokio::test]
    async fn progress_records_roundtrip_all_variants_through_sealed_units() {
        let (_raw, units) = sealed_store().await;
        let (issuer, child) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let writer = EraseProgressRecords::new(sealing.as_ref(), "test");
        let object = audited_name(&ObjectKey::new("~objects/a/0").unwrap());

        writer.write(issuer, 7, &EraseProgress::Covered { db: *child.as_bytes(), through: 11 }).await.unwrap();
        writer.write(issuer, 7, &EraseProgress::Covered { db: *child.as_bytes(), through: 19 }).await.unwrap();
        writer.write(issuer, 7, &EraseProgress::Audited { object: object.clone() }).await.unwrap();
        writer.write(issuer, 7, &EraseProgress::Landed { landing: "l1".into() }).await.unwrap();
        writer.write(issuer, 7, &EraseProgress::Landed { landing: "l2".into() }).await.unwrap();
        writer.write(issuer, 7, &EraseProgress::Judged { landing: "l1".into() }).await.unwrap();
        writer.write(issuer, 7, &EraseProgress::Keyring { lineage: [3; 16], keyring: [4; 16] }).await.unwrap();
        keys.publish().await.unwrap();

        let reader = EraseProgressRecords::new(units.as_ref(), "test");
        assert_eq!(reader.covered(issuer, 7).await.unwrap(), BTreeMap::from([(child, 19)]));
        assert!(reader.audited(issuer, 7).await.unwrap().contains(&object));
        assert!(reader.is_audited(issuer, 7, &object).await.unwrap());
        assert!(!reader.is_audited(issuer, 7, "absent").await.unwrap());
        assert_eq!(reader.unjudged(issuer, 7).await.unwrap(), vec!["l2".to_owned()]);
        let evidence = reader.evidence(issuer, 7).await.unwrap();
        assert_eq!(evidence.keyrings, BTreeSet::from([KeyringId { lineage: LineageId([3; 16]), keyring: [4; 16] }]));
        assert!(!evidence.recovery_settled());

        let (keys, sealing) = sealing_handle(&units, issuer).await;
        EraseProgressRecords::new(sealing.as_ref(), "test")
            .write(issuer, 7, &EraseProgress::RecoveryInStep { keyrings: evidence.keyrings_digest() }).await.unwrap();
        keys.publish().await.unwrap();
        assert!(reader.evidence(issuer, 7).await.unwrap().recovery_settled());
    }

    #[tokio::test]
    async fn a_plaintext_plant_under_erase_progress_aborts_read() {
        let (raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(3);
        let value = EraseProgress::Landed { landing: "planted".into() };
        let (bytes, digest) = canonical_bytes(&value).unwrap();
        let key = EraseProgressRecords::new(units.as_ref(), "test").record_key(issuer, 4, &digest).unwrap();
        raw.plant(&key, Bytes::from(bytes)).await;

        let err = EraseProgressRecords::new(units.as_ref(), "test").read_all(issuer, 4).await.unwrap_err();
        assert!(matches!(err.code.name, "rtdb.storage/corrupt-unit" | "rtdb.storage/malformed-unit"), "{err:?}");
    }

    #[tokio::test]
    async fn a_unit_copied_to_another_progress_digest_name_aborts_read() {
        let (raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(4);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let value = EraseProgress::Landed { landing: "real".into() };
        let (_, real_digest) = canonical_bytes(&value).unwrap();
        EraseProgressRecords::new(sealing.as_ref(), "test").write(issuer, 5, &value).await.unwrap();
        keys.publish().await.unwrap();

        let src = EraseProgressRecords::new(units.as_ref(), "test").record_key(issuer, 5, &real_digest).unwrap();
        let dst = EraseProgressRecords::new(units.as_ref(), "test").record_key(issuer, 5, &[0xaa; 32]).unwrap();
        let ciphertext = raw.read(&src).await;
        raw.plant(&dst, ciphertext).await;

        let err = EraseProgressRecords::new(units.as_ref(), "test").read_all(issuer, 5).await.unwrap_err();
        assert!(matches!(err.code.name, "rtdb.storage/corrupt-unit" | "rtdb.storage/malformed-unit"), "{err:?}");
    }

    #[tokio::test]
    async fn a_sealed_record_under_another_digest_name_and_a_malformed_key_abort_read() {
        let (_raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(5);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let records = EraseProgressRecords::new(units.as_ref(), "test");

        let value = EraseProgress::Landed { landing: "a".into() };
        let (bytes, _) = canonical_bytes(&value).unwrap();
        let wrong_digest_key = records.record_key(issuer, 6, &[0xbb; 32]).unwrap();
        erase_ledger::put_unit(sealing.as_ref(), wrong_digest_key, Bytes::from(bytes)).await.unwrap();
        let extra = ObjectKey::new(format!("{}/{:016x}/not-a-digest/extra", EraseProgressRecords::issuer_prefix("test", issuer), 8u64)).unwrap();
        erase_ledger::put_unit(sealing.as_ref(), extra, Bytes::from_static(b"x")).await.unwrap();
        keys.publish().await.unwrap();

        assert_eq!(records.read_all(issuer, 6).await.unwrap_err().code.name, "rtdb.multi/erase-progress");
        assert_eq!(records.read_all(issuer, 8).await.unwrap_err().code.name, "rtdb.multi/erase-progress");
    }
}
