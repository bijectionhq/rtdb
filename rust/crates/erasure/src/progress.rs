//! Erase-job progress records in their own sealed family (`KeyFamily::EraseProgress`).
//!
//! Every progress fact is a closed, subject-free [`EraseProgress`] value sealed under the issuer's
//! publication keyring at `data/<domain>/erase-progress/<issuer>/<position:016x>/<sha256-digest>`.
//! A listing only nominates keys; every read opens, verifies the SHA-256 value digest against the
//! key name, and decodes the canonical CBOR body. Any malformed key, opening error, digest mismatch,
//! or decode failure aborts the pass.

use rtdb_unit_contract::scoped_path::ScopedObjectPath;
use rtdb_unit_store::unit_store::UnitStore;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use bytes::Bytes;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_keys::names::KeyringId;
use rtdb_erase_ledger::erase_ledger;
use rtdb_index::generation::RouterRetirement;
use rtdb_store::ObjectRead;
use rtdb_value::error::{Anomaly, Result};
use rtdb_storage_encoding::ordered_hex::{hex_bytes, parse_hex_bytes, parse_u64_hex16};
use rtdb_storage_encoding::{coord::Version, id::Iid};
use crate::audits::{Audits, answers_each};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod closing_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod progress_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reader_lease;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod work;

pub use work::RewriteWork;

/// A closed, subject-free progress fact recorded by the erase or audit pass.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum EraseProgress {
    /// The erase pass covered `db` through its published root at `through`.
    Covered { db: [u8; 16], through: u64 },
    /// The audit pass read the object named by its SHA-256 digest `object` clean.
    Audited { object: String },
    /// The audit pass read these digest-based object names clean.
    AuditedBatch { objects: BTreeSet<String> },
    /// Punctures for this erase landed without a keeper witness to judge them.
    Landed { landing: String },
    /// A later pass's keeper witness judged the earlier unjudged landing `landing`.
    Judged { landing: String },
    /// The pass named `pass` patched `patched` files, punctured `punctured` objects and `sketch_pages` sketch pages of
    /// an erased table, recorded once its swaps landed and whatever its audit then found. Each pass records its own
    /// work under its own name, so the passes of an erase split across attempts add up.
    /// Partial work still counts and can change the recovery digest. It cannot discharge a claim.
    Swept { pass: [u8; 16], patched: u64, punctured: u64, sketch_pages: u64, index_sections: u64, lost: bool },
    /// A pass whose audit passed settled the erase's store surfaces by `at_micros`, the upper bound of a
    /// keeper-witnessed time read after the audit. A pass that no witness answers records none, and the next one audits again.
    Settled {
        at_micros: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        family_mask_digest: Option<[u8; 32]>,
        /// The passes whose writes and failed audits this pass read before it began, and the pass itself. Its audit passed
        /// after all of them. Empty where the pass had nothing to audit.
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        answers: BTreeSet<[u8; 16]>,
    },
    /// One immutable registration before any swap of this rebuild, including successor-only rings.
    SwapIntent { pass: [u8; 16], attempt: [u8; 16], send_until: NonZeroU64, rings: BTreeSet<KeyringId> },
    /// A pass found the recovery region's copy of every keyring the erase recorded, the set whose
    /// [`EraseEvidence::keyrings_digest`] is `keyrings`, holding what the serving region's copy holds.
    RecoveryInStep { keyrings: [u8; 32], lease_until: i64 },
    /// The issuer confirmed a router's retirement after replacing its sections and purging its model, by the
    /// keeper-witnessed upper bound `at_micros` read after the confirmation.
    RouterRetired { retirement: RouterRetirement, at_micros: i64 },
    /// Before rewriting, a pass records members whose reachable files may hold the erase's units.
    /// The claim also records clear members, previously named members whose roots are gone, and members with unresolved staging custody.
    /// Only a loss-free matching `Swept` record completes the claim.
    RewriteClaimed {
        pass: [u8; 16],
        owners: BTreeSet<[u8; 16]>,
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        clear: BTreeSet<[u8; 16]>,
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        retired: BTreeSet<[u8; 16]>,
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        staged: BTreeSet<[u8; 16]>,
    },
    /// The database `db` of the erase's family window holds no live root, and its settled disposal, judged past its regional key
    /// leases by keeper time, ended its log at `end` (SHARD-v2 R53): every file it held is gone, which discharges it in the
    /// purge receipt.
    Disposed { db: [u8; 16], end: u64 },
    /// Every log frame of `db` at or before the erase's time lies at or below `through`, and each segment holding one is
    /// dropped: its key tombstoned in both regions and its key leases past by keeper time, judged at the
    /// keeper-witnessed upper bound `at_micros`.
    FramesDestroyed { db: [u8; 16], through: u64, at_micros: i64 },
    /// A review found `held` holding frames of `db`, first at the keeper-witnessed `since_micros`. Recorded again only when
    /// the reason changes. It is a report and evidence of nothing: `FramesDestroyed` alone ends it.
    FramesHeld { db: [u8; 16], held: rtdb_erase_ledger::purge::FramesHeld, since_micros: i64 },
    /// `db` stores no catalog image, census page or unrooted upload that can hold what the erase covers: every root it
    /// keeps, the oldest at `through`, reflects the erase, and collection finished with everything older.
    /// `lower` and `at_micros` are the lower and upper bounds of the keeper witness that judged it.
    ImagesRetired { db: [u8; 16], through: u64, inventory: [u8; 32], keyrings: [u8; 32], lower: i64, at_micros: i64 },
    /// Everything `db` publishes from now on, and every root it published in `held`, holds nothing the erase covers: a pass
    /// walked its roots with a clean audit once its history had resolved the erase, or it was born on such a root.
    /// `newest` is the position of its newest root at that walk, absent where it had published none. A fork of `db` that
    /// a pass did not walk is judged by this alone.
    /// `knew` names the owed roots that the audit of the walk judged. A root above one it did not know is not proven by position.
    /// `answers` names the passes whose writes and failed audits the audit of the walk came after. A pass that wrote or
    /// failed later can have left a covered row in a later root, so the walk proves nothing until an audit has passed again.
    Walked {
        db: [u8; 16],
        newest: Option<u64>,
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        held: BTreeSet<(u64, [u8; 32])>,
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        knew: BTreeSet<(u64, [u8; 32])>,
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        answers: BTreeSet<[u8; 16]>,
    },
    /// The root of `db` at `at` can name files written under masks that lack the erase, and no job judged them yet. Its
    /// writer records it before it publishes the root with the job only armed. Until a [`Self::RootsJudged`] names the
    /// root, every pass is due for `db` and the erase has no receipt.
    RootOwed { db: [u8; 16], at: u64, root: [u8; 32] },
    /// An audit passed over the files that these roots of `db` name, each pending or owed. It opened each of them itself, or a
    /// published root above it. `at_micros` is the upper bound of a keeper-witnessed time read after the audit, so a line that
    /// rests on such a root is dated no earlier.
    RootsJudged { db: [u8; 16], roots: BTreeSet<(u64, [u8; 32])>, at_micros: i64 },
    /// An audit that passed read, by unit, the files of the issuer's own root at `through`, which is at or past the erase, for
    /// rows that the unit index missed. Until one did, the erase has no receipt.
    ///
    /// It proves that no reader opens such a row in those files. It does not prove that the row is absent: a page whose key was
    /// destroyed counts as clean.
    Searched { through: u64 },
    /// Nothing is left to search by unit for the issuer. It ended without a searched root at or past the erase, none of its
    /// roots is left, no upload of it is open, and each of `relatives`, which can still read its files, had them searched.
    ///
    /// It is no search. It says nothing of the end of the disposal either, which can wait for each living fork
    /// ([`Self::Disposed`]).
    NothingLeftToSearch { relatives: BTreeSet<[u8; 16]> },
    /// An audit found a row of the erase still reachable after a pass. It is recorded before the pass goes on and never
    /// withdrawn: an upload of that pass, or of a later erase planned after it, can hold the row. It names its pass, so a
    /// second failure is a record of its own. Only a pass that began after it and whose audit passed answers it
    /// ([`Self::Settled`]).
    AuditFailed { pass: [u8; 16], family_mask_digest: [u8; 32] },
}

/// What the erase job recorded for one erase, read from its progress records at once.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EraseEvidence {
    /// Verified physical review records, scoped to their original job even when a later pass discharges it.
    pub physical_reviews: BTreeSet<(u64, [u8; 32])>,
    /// The newest root through which each database was covered.
    pub covered: BTreeMap<Uuid, u64>,
    /// The oldest root through which each database was covered: the first one to hold no file the erase reached.
    pub covered_from: BTreeMap<Uuid, u64>,
    /// The digest names of the objects the audit read clean.
    pub audited: BTreeSet<String>,
    /// The files patched, objects punctured and sketch pages punctured, summed over every pass that recorded its work.
    pub patched: u64,
    pub punctured: u64,
    pub sketch_pages: u64,
    /// The index sections rewritten, summed over every pass.
    pub index_sections: u64,
    /// What the audits of the erase found.
    pub audits: Audits,
    /// The puncture landings recorded without a keeper witness, and those a later witness judged.
    pub landed: BTreeSet<String>,
    pub judged: BTreeSet<String>,
    /// Every keyring a pass of the erase punctured or was about to: the key-home objects with a copy in each region.
    pub keyrings: BTreeSet<KeyringId>,
    /// Even a second puncture on the same ring invalidates its old confirmation.
    pub attempts: BTreeMap<[u8; 16], SwapIntent>,
    /// The keyring sets, by [`Self::keyrings_digest`], whose recovery-region copies a pass found in step.
    pub recovery_in_step: BTreeMap<[u8; 32], i64>,
    /// Router retirements committed by the place owners and witnessed after their physical purge.
    pub router_retirements: BTreeSet<RouterRetirement>,
    /// When each router retirement was confirmed, by the latest record of it.
    pub router_retired_at: BTreeMap<RouterRetirement, i64>,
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
    /// The databases whose frames at or before the erase are destroyed, with the log position that bounds them.
    pub destroyed_frames: BTreeMap<[u8; 16], u64>,
    /// When each database's frame destruction was judged, by the latest record of it.
    pub destroyed_frames_at: BTreeMap<[u8; 16], i64>,
    /// What the newest review to change its finding found holding each database's frames, with that review's time.
    pub held_frames: BTreeMap<[u8; 16], (i64, rtdb_erase_ledger::purge::FramesHeld)>,
    /// The databases that store nothing from before the erase outside their data files, with the oldest root each keeps.
    pub retired_images: BTreeMap<([u8; 16], [u8; 32]), i64>,
    /// When each of those retirements was judged, by the upper bound of the witness that recorded its `lower`.
    pub retired_images_at: BTreeMap<([u8; 16], [u8; 32]), i64>,
    /// What each walk proved of the roots each database had published and will publish. Each stands alone. A walk whose
    /// audit came before a write or a failed audit of the erase is left out.
    pub walks: BTreeMap<Uuid, BTreeSet<Walk>>,
    /// The roots each database published over files that can lack the erase's mask.
    pub owed_roots: BTreeMap<Uuid, BTreeSet<(u64, [u8; 32])>>,
    /// The pending and owed roots of each database that an audit passed over, and by when the last one did.
    pub judged_roots: BTreeMap<Uuid, BTreeMap<(u64, [u8; 32]), i64>>,
    /// The newest root over which the erase was searched by unit ([`EraseProgress::Searched`]).
    pub searched: Option<u64>,
    /// The issuer ended, and no reader is left whose files were not searched ([`EraseProgress::NothingLeftToSearch`]).
    pub nothing_left_to_search: bool,
    /// The work each pass recorded, by the pass: patched, punctured, sketch pages and index sections.
    pub swept_by_pass: BTreeMap<[u8; 16], RewriteWork>,
}

/// The roots of one database proved to hold nothing an erase covers ([`EraseProgress::Walked`]).
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Walk {
    pub newest: Option<u64>,
    pub held: BTreeSet<(u64, [u8; 32])>,
    /// The owed roots that the audit of the walk judged.
    pub knew: BTreeSet<(u64, [u8; 32])>,
    /// The passes whose writes and failed audits the audit of the walk came after.
    pub answers: BTreeSet<[u8; 16]>,
}

/// The entire set is published as one sealed value. A rebuild never extends an earlier attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SwapIntent {
    pub pass: [u8; 16],
    pub send_until: NonZeroU64,
    pub rings: BTreeSet<KeyringId>,
}

impl SwapIntent {
    fn raise_floors(&self, floors: &mut BTreeMap<KeyringId, NonZeroU64>, through: u64) {
        if !progress_step::included_generation(self.send_until.get(), through) { return; }
        for &ring in &self.rings {
            let bound = floors.entry(ring).or_insert(self.send_until);
            *bound = (*bound).max(self.send_until);
        }
    }

    fn hash_into(&self, hash: &mut Sha256) {
        hash.update(self.pass);
        hash.update(self.send_until.get().to_be_bytes());
        hash_rings(hash, &self.rings);
    }
}

fn hash_rings(hash: &mut Sha256, rings: &BTreeSet<KeyringId>) {
    hash.update((rings.len() as u64).to_be_bytes());
    for ring in rings {
        hash.update(ring.lineage.0);
        hash.update(ring.keyring);
    }
}

/// Bring this claim and the previous (possibly abandoned) claim's slots
/// to the front of a fresh sorted inventory. Across wrap both residues can
/// coincide. In that case the second item is still distinct.
pub(crate) fn prioritize_review<T>(items: &mut [T], turn: u64) {
    if items.len() < 2 { return; }
    let width = items.len() as u64;
    let current = (turn % width) as usize;
    let prior = (turn.wrapping_sub(1) % width) as usize;
    items.swap(0, current);
    if prior != current {
        items.swap(1, if prior == 0 { current } else { prior });
    }
}

impl EraseEvidence {
    /// The owed roots of `database`.
    pub(crate) fn owed_of(&self, database: Uuid) -> BTreeSet<(u64, [u8; 32])> {
        self.owed_roots.get(&database).cloned().unwrap_or_default()
    }

    /// Of each root of `roots`, whether an audit passed over the files that `database` reads through it.
    pub(crate) fn judged(&self, database: Uuid, roots: &BTreeSet<(u64, [u8; 32])>) -> Vec<bool> {
        self.judged_at(database, roots).into_iter().map(|at| at.is_some()).collect()
    }

    /// Of each root of `roots`, by when an audit had passed over the files that `database` reads through it.
    pub(crate) fn judged_at(&self, database: Uuid, roots: &BTreeSet<(u64, [u8; 32])>) -> Vec<Option<i64>> {
        let judged = self.judged_roots.get(&database);
        roots.iter().map(|root| judged.and_then(|judged| judged.get(root).copied())).collect()
    }

    /// Whether the erase at `position` of `issuer` still waits for an audit that reads a root at or past it by unit. An issuer
    /// that ended is searched no more once its disposal settled or nothing is left to search.
    pub(crate) fn owes_search(&self, issuer: Uuid, position: u64, entry: &rtdb_erase_ledger::erase_ledger::Entry) -> bool {
        crate::searched_step::search_owed(
            entry.units.len(), entry.rows_owed, position, self.searched,
            self.nothing_left_to_search || self.disposed.contains_key(issuer.as_bytes()),
        )
    }

    /// Whether a database published a root over files that can lack the erase's mask, which no audit passed over since. A
    /// settled disposal ends its roots.
    pub fn owes_a_root(&self) -> bool {
        self.owed_roots.keys().any(|database| self.database_owes_a_root(*database))
    }

    /// [`Self::owes_a_root`] for `database` alone.
    pub(crate) fn database_owes_a_root(&self, database: Uuid) -> bool {
        progress_step::database_owes_root_flag(
            self.disposed.contains_key(database.as_bytes()),
            crate::joins::all_judged(&self.judged(database, &self.owed_of(database))),
        )
    }

    /// Whether an audit of the erase is owed: one failed, or a pass registered or did a rewrite, and no audit that passed
    /// followed. A pass that stopped between its swaps and its audit owes one too.
    pub fn audit_owed(&self) -> bool {
        self.audits.owed_after(&self.writers().into_iter().collect::<Vec<_>>())
    }

    /// Whether no receipt may be published before another audit: one is owed, or a relative owes a root that none judged.
    pub fn waits_for_audit(&self) -> bool {
        progress_step::waits_for_audit_flag(self.audit_owed(), self.owes_a_root())
    }

    /// Whether an audit under the family mask `mask` passed after every rewrite and every failed audit of the erase.
    pub(crate) fn audited_under(&self, mask: &[u8; 32]) -> bool {
        progress_step::audited_under_flag(self.audits.passed_under(mask), self.audit_owed())
    }

    /// The passes that registered a swap or recorded work.
    fn writers(&self) -> BTreeSet<[u8; 16]> {
        self.attempts.values().map(|intent| intent.pass)
            .chain(self.swept_by_pass.iter()
                .filter(|(_, work)| work.wrote())
                .map(|(pass, _)| *pass))
            .collect()
    }

    /// Whether `pass` registered a swap or recorded work.
    pub(crate) fn wrote(&self, pass: [u8; 16]) -> bool { self.writers().contains(&pass) }

    /// The passes that an audit has to come after: those that wrote, and those whose audit failed.
    pub(crate) fn to_answer(&self) -> BTreeSet<[u8; 16]> {
        let mut passes = self.writers();
        passes.extend(self.audits.failures().iter().copied());
        passes
    }

    /// What an audit answers if it passes in `pass`, which read this evidence before it began.
    pub(crate) fn answered_by(&self, pass: [u8; 16]) -> BTreeSet<[u8; 16]> {
        let mut answers = self.to_answer();
        answers.insert(pass);
        answers
    }

    /// Whether `database`'s frames at or before the erase are destroyed: by recorded covered drops, or by its settled disposal.
    pub fn frames_destroyed(&self, database: Uuid) -> bool {
        progress_step::frames_destroyed_flag(
            self.destroyed_frames.contains_key(database.as_bytes()),
            self.disposed.contains_key(database.as_bytes()),
        )
    }

    /// When `database`'s frames at or before the erase were proved destroyed: its recorded destruction's time, or for a
    /// settled disposal the settlement the same pass recorded. `None` while owed or where no time was recorded.
    pub fn frames_destroyed_at(&self, database: Uuid) -> Option<i64> {
        progress_step::frames_destroyed_time(
            self.destroyed_frames_at.get(database.as_bytes()).copied(),
            self.audits.passed_at(),
            self.disposed.contains_key(database.as_bytes()),
        )
    }

    /// What the last review found holding `database`'s frames, while [`Self::frames_destroyed_at`] has no time for their
    /// destruction: until then the receipt waits for them.
    pub fn frames_held(&self, database: Uuid) -> Option<(i64, rtdb_erase_ledger::purge::FramesHeld)> {
        let held = self.held_frames.get(database.as_bytes()).copied();
        if progress_step::frames_held_visible(held.is_some(), self.frames_destroyed_at(database).is_some()) {
            held
        } else {
            None
        }
    }

    /// Whether `database` stores no image or upload from before the erase: by recorded evidence, or by its settled disposal.
    pub fn images_retired(&self, database: Uuid) -> bool {
        self.images_retired_for(database, self.keyrings_digest())
    }

    /// When `database` was proved to store no image or upload from before the erase, as [`Self::images_retired`] judges
    /// it. `None` while owed or where no time was recorded.
    pub fn images_retired_at(&self, database: Uuid) -> Option<i64> {
        let is_disposed = self.disposed.contains_key(database.as_bytes());
        let digest = self.keyrings_digest();
        let retired = self.images_retired_for(database, digest);
        match progress_step::images_retired_time_source(is_disposed, retired) {
            progress_step::RetiredTimeSource::DisposedAudit => self.audits.passed_at(),
            progress_step::RetiredTimeSource::Recorded => self.retired_images_at.get(&(*database.as_bytes(), digest)).copied(),
            progress_step::RetiredTimeSource::None => None,
        }
    }

    /// Use one digest computed from this fold across a whole membership check.
    pub(crate) fn images_retired_for(&self, database: Uuid, digest: [u8; 32]) -> bool {
        let retired = self.retired_images.get(&(*database.as_bytes(), digest)).copied();
        let expired = retired.is_some_and(|lower| self.expired_for(digest, lower));
        progress_step::images_retired_flag(self.disposed.contains_key(database.as_bytes()), retired.is_some(), expired)
    }

    /// A higher inclusive floor covers every earlier generation of this ring.
    /// Collection restricts this fold to the cohorts whose leases it is reclaiming.
    pub(crate) fn swap_floors(&self, through: u64) -> BTreeMap<KeyringId, NonZeroU64> {
        let mut floors = BTreeMap::new();
        for intent in self.attempts.values() {
            intent.raise_floors(&mut floors, through);
        }
        floors
    }

    /// Collection and disposal need exclusion before probing reach. Neither
    /// starts a reader deadline or confirms an entire recovery cohort here.
    pub(crate) async fn close_swaps(&self, store: &UnitStore, through: u64) -> Result<bool> {
        let mut closed = Ok(true);
        for (ring, generation) in self.swap_floors(through) {
            closed = closing_step::with(closed, store.keys().close_swaps(ring, generation).await.map(|receipt| receipt.is_some()));
        }
        Ok(closed?)
    }

    /// Every recorded ring comes from a SwapIntent. Preserve one followed receipt
    /// per maximum until all paths are fenced. Another writer may advance a live
    /// ring during this walk, so confirm it against the primary after the barrier.
    pub(crate) async fn settle_keyrings(&self, store: &UnitStore, turn: u64) -> Result<bool> {
        let floors = self.swap_floors(u64::MAX);
        self.check_targets(&floors)?;
        let mut floors: Vec<_> = floors.into_iter().collect();
        prioritize_review(&mut floors, turn);
        let mut receipts = Vec::with_capacity(floors.len());
        // A live pass has no rotating claim. Visit every pair even if the first
        // close refuses. Preserve the first error and require a complete barrier.
        let mut failure = None;
        for pair in floors.chunks(2) {
            let closes = pair.iter().map(|&(ring, generation)| store.keys().close_swaps(ring, generation));
            let results = bijection_effects::join_all(closes).await;
            for result in results {
                let (receipt, first) = closing_step::collect_close(failure, result);
                failure = first;
                receipts.extend(receipt);
            }
        }
        if !closing_step::closure_barrier(floors.len(), receipts.len(), failure)? { return Ok(false); }
        Self::confirm_keyrings(store, receipts).await
    }

    fn check_targets(&self, floors: &BTreeMap<KeyringId, NonZeroU64>) -> Result<()> {
        if !floors.keys().eq(self.keyrings.iter()) {
            return Err(fault("Erase keyrings disagree with registered swap targets"));
        }
        Ok(())
    }

    async fn confirm_keyrings(store: &UnitStore, receipts: Vec<rtdb_keys::keyrings::ClosedSwaps>) -> Result<bool> {
        let mut confirmed = Ok(true);
        for closure in receipts {
            let current = store.keys().confirm_swaps(&closure).await;
            confirmed = closing_step::with(confirmed, current);
        }
        Ok(confirmed?)
    }

    /// Whether some pass recorded what it was about to puncture and never what it did: it stopped, or it runs now.
    pub fn has_unfinished_pass(&self) -> bool {
        self.attempts.values().any(|attempt| !self.swept_by_pass.contains_key(&attempt.pass))
    }

    pub(crate) fn reader_leases_expired(&self, lower: i64) -> bool {
        self.expired_for(self.keyrings_digest(), lower)
    }

    fn expired_for(&self, digest: [u8; 32], lower: i64) -> bool {
        reader_lease::expired(self.keyrings.len(), self.punctured, self.recovery_in_step.get(&digest).copied(), lower)
    }

    /// Each model named by the erase needs an issuer retirement strictly after the erase cut.
    pub fn retired_routers(
        &self, issuer: [u8; 16], erased_at: Version, models: impl IntoIterator<Item = Iid>,
    ) -> Option<BTreeSet<RouterRetirement>> {
        models.into_iter().map(|model| {
            self.router_retirements.iter().find(|retirement| {
                retirement.database == issuer && retirement.model == model && retirement.retired_at > erased_at
            }).copied()
        }).collect()
    }

    /// Every member any pass named remains in scope until its disposal has settled.
    pub fn claimed_members(&self) -> BTreeSet<[u8; 16]> {
        self.rewrite_claims.values().chain(self.rewrite_clear.values()).flatten().copied()
            .chain(self.rewrite_retired.iter().copied()).collect()
    }

    /// A missing work record and a partial sweep both require a fresh claim (SHARD-v2 R53).
    pub fn unfinished_rewrites(&self) -> BTreeSet<[u8; 16]> {
        self.rewrite_claims.keys().filter(|pass| self.swept_by_pass.get(*pass).is_none_or(|work| work.lost)).copied().collect()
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

    /// Whether every landing recorded without a witness was judged since.
    pub fn landings_judged(&self) -> bool {
        self.landed.is_subset(&self.judged)
    }

    fn hash_attempts(&self, hash: &mut Sha256) {
        hash.update((self.attempts.len() as u64).to_be_bytes());
        for (attempt, intent) in &self.attempts {
            hash.update(attempt);
            intent.hash_into(hash);
        }
    }

    fn hash_swept_and_rings(&self, hash: &mut Sha256) {
        let count = self.swept_by_pass.values().filter(|work| progress_step::swept_has_punctures(work.punctured)).count();
        hash.update((count as u64).to_be_bytes());
        for (pass, work) in &self.swept_by_pass {
            if progress_step::swept_has_punctures(work.punctured) { hash.update(pass); }
        }
        hash_rings(hash, &self.keyrings);
    }

    /// The SHA-256 digest of rings, pre-swap intents and completed puncturing passes: what a pass confirms the recovery region holds.
    pub fn keyrings_digest(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"rtdb.erase.keyrings.v3");
        self.hash_attempts(&mut hash);
        self.hash_swept_and_rings(&mut hash);
        hash.finalize().into()
    }

    /// Whether the recovery region holds no copy of a key the erase punctured: it punctured none, or a pass found the
    /// recovery copy of every keyring recorded so far in step. A keyring a later pass records reopens it until a pass
    /// confirms the larger set.
    pub fn recovery_settled(&self) -> bool {
        reader_lease::in_step(self.keyrings.len(), self.punctured, self.recovery_in_step.get(&self.keyrings_digest()).copied())
    }
}

fn fault(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::ERASE_PROGRESS, message.to_string())
}

/// The version of a progress record. Its name digests these bytes with the rest.
const PROGRESS: &[u8] = rtdb_storage_encoding::format_tag::named(b"rtdb/erase-progress/v1\0");

fn canonical_bytes(value: &EraseProgress) -> Result<(Vec<u8>, [u8; 32])> {
    let mut bytes = PROGRESS.to_vec();
    ciborium::into_writer(value, &mut bytes).map_err(fault)?;
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    Ok((bytes, digest))
}

/// The digest name an audited object is recorded under, so no progress value carries a raw key.
#[cfg(test)]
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
    pub fn issuer_prefix(domain: &str, issuer: Uuid) -> Result<ScopedObjectPath> {
        Ok(ScopedObjectPath::new(format!("data/{domain}/erase-progress"), issuer)?)
    }

    fn position_prefix(&self, issuer: Uuid, position: u64) -> Result<ObjectKey> {
        Ok(Self::issuer_prefix(self.domain, issuer)?.object(format!("{position:016x}"))?)
    }

    fn record_key(&self, issuer: Uuid, position: u64, digest: &[u8; 32]) -> Result<ObjectKey> {
        Ok(self.position_prefix(issuer, position)?.join(&ObjectKey::new(hex_bytes(digest))?)?)
    }

    /// Writes `value` create-only under its canonical SHA-256 value-digest name.
    pub async fn write(&self, issuer: Uuid, position: u64, value: &EraseProgress) -> Result<()> {
        let (bytes, digest) = canonical_bytes(value)?;
        let key = self.record_key(issuer, position, &digest)?;
        erase_ledger::put_unit(self.store, key, Bytes::from(bytes)).await?;
        Ok(())
    }

    /// Reads and verifies every progress record for `issuer`'s erase at `position`.
    /// Lists only to nominate; every listed key is parsed strictly, opened, digest-checked against
    /// its key name, and decoded. Any malformed key, opening error, digest mismatch, or decode
    /// error aborts the call.
    pub async fn read_all(&self, issuer: Uuid, position: u64) -> Result<Vec<EraseProgress>> {
        Ok(self.open_records(issuer, position).await?.into_values().collect())
    }

    async fn open_records(&self, issuer: Uuid, position: u64) -> Result<BTreeMap<[u8; 32], EraseProgress>> {
        let prefix = self.position_prefix(issuer, position)?;
        let mut records = BTreeMap::new();
        for object in self.store.list(Some(&prefix)).await? {
            let digest = parse_progress_digest(prefix.as_str(), &object.key)?;
            let bytes = self.store.read_object(&object.key, ObjectRead::Whole).await?;
            let record = verify_and_decode(&object.key, digest, &bytes)?;
            if records.insert(digest, record).is_some() {
                return Err(fault("The erase progress inventory repeats a physical record"));
            }
        }
        Ok(records)
    }

    /// Disposal also covers positions whose ledger entry has already been retired.
    pub(crate) async fn close_issuer_swaps(&self, issuer: Uuid) -> Result<bool> {
        let directory = Self::issuer_prefix(self.domain, issuer)?;
        let mut positions = BTreeSet::new();
        for object in self.store.list(Some(directory.key())).await? {
            let at = directory.name(object.key.as_str()).and_then(|path| path.split_once('/'))
                .and_then(|(at, _)| parse_u64_hex16(at)).ok_or_else(|| fault("Malformed erase progress position"))?;
            positions.insert(at);
        }
        let mut closed = Ok(true);
        for position in positions {
            let done = async {
                self.evidence(issuer, position).await?.close_swaps(self.store, u64::MAX).await
            }.await;
            closed = closing_step::with(closed, done);
        }
        closed
    }

    /// The newest root through which the erase job covered each database for `(issuer, position)`,
    /// built strictly from opened and verified [`EraseProgress::Covered`] units.
    pub async fn covered(&self, issuer: Uuid, position: u64) -> Result<BTreeMap<Uuid, u64>> {
        let mut out: BTreeMap<Uuid, u64> = BTreeMap::new();
        for record in self.read_all(issuer, position).await? {
            if let EraseProgress::Covered { db, through } = record {
                let entry = out.entry(Uuid::from_bytes(db)).or_default();
                *entry = progress_step::max_u64(*entry, through);
            }
        }
        Ok(out)
    }

    fn record_physical_review(out: &mut EraseEvidence, position: u64, digest: [u8; 32], record: &EraseProgress) {
        if matches!(record, EraseProgress::FramesDestroyed { .. } | EraseProgress::ImagesRetired { .. }
            | EraseProgress::Disposed { .. } | EraseProgress::RouterRetired { .. } | EraseProgress::RewriteClaimed { .. })
        {
            out.physical_reviews.insert((position, digest));
        }
    }

    fn fold_work_record(out: &mut EraseEvidence, record: EraseProgress) -> Option<EraseProgress> {
        match record {
            EraseProgress::Covered { db, through } => {
                let entry = out.covered.entry(Uuid::from_bytes(db)).or_default();
                *entry = progress_step::max_u64(*entry, through);
                let first = out.covered_from.entry(Uuid::from_bytes(db)).or_insert(through);
                *first = progress_step::min_u64(*first, through);
            }
            EraseProgress::Audited { object } => { out.audited.insert(object); }
            EraseProgress::AuditedBatch { objects } => { out.audited.extend(objects); }
            other => return Self::fold_pass_record(out, other),
        }
        None
    }

    fn fold_pass_record(out: &mut EraseEvidence, record: EraseProgress) -> Option<EraseProgress> {
        match record {
            EraseProgress::Landed { landing } => { out.landed.insert(landing); }
            EraseProgress::Judged { landing } => { out.judged.insert(landing); }
            EraseProgress::Swept { pass, patched, punctured, sketch_pages, index_sections, lost } => {
                Self::add_work(out, pass, RewriteWork { patched, punctured, sketch_pages, index_sections, lost });
            }
            other => return Some(other),
        }
        None
    }

    fn add_work(out: &mut EraseEvidence, pass: [u8; 16], work: RewriteWork) {
        let RewriteWork { patched, punctured, sketch_pages, index_sections, .. } = work;
        let by_pass = out.swept_by_pass.entry(pass).or_default();
        *by_pass = by_pass.add(work);
        out.index_sections = progress_step::saturating_add_u64(out.index_sections, index_sections);
        // Each pass names its own record, and a pass that writes it again writes the same unit, so every
        // record read is one pass's distinct work.
        out.patched = progress_step::saturating_add_u64(out.patched, patched);
        out.punctured = progress_step::saturating_add_u64(out.punctured, punctured);
        out.sketch_pages = progress_step::saturating_add_u64(out.sketch_pages, sketch_pages);
    }

    fn record_intent(out: &mut EraseEvidence, pass: [u8; 16], attempt: [u8; 16], send_until: NonZeroU64, rings: BTreeSet<KeyringId>) -> Result<()> {
        if progress_step::swap_intent_rejected(rings.is_empty(), out.attempts.contains_key(&attempt)) {
            return Err(fault("Empty or conflicting erase swap intent"));
        }
        out.keyrings.extend(rings.iter().copied());
        out.attempts.insert(attempt, SwapIntent { pass, send_until, rings });
        Ok(())
    }

    fn fold_ring_and_claim_record(out: &mut EraseEvidence, record: EraseProgress) -> Result<Option<EraseProgress>> {
        match record {
            EraseProgress::Settled { at_micros, family_mask_digest, answers } => {
                out.audits.record_passed(at_micros, family_mask_digest, &answers.into_iter().collect::<Vec<_>>());
            }
            EraseProgress::SwapIntent { pass, attempt, send_until, rings } => {
                Self::record_intent(out, pass, attempt, send_until, rings)?;
            }
            EraseProgress::RecoveryInStep { keyrings, lease_until } => {
                out.recovery_in_step.entry(keyrings).and_modify(|old| *old = progress_step::max_i64(*old, lease_until)).or_insert(lease_until);
            }
            other => return Ok(Self::fold_retirement_and_claim_record(out, other)),
        }
        Ok(None)
    }

    fn fold_retirement_and_claim_record(out: &mut EraseEvidence, record: EraseProgress) -> Option<EraseProgress> {
        match record {
            EraseProgress::RouterRetired { retirement, at_micros } => {
                out.router_retirements.insert(retirement);
                out.router_retired_at.entry(retirement).and_modify(|old| *old = progress_step::max_i64(*old, at_micros)).or_insert(at_micros);
            }
            EraseProgress::RewriteClaimed { pass, owners, clear, retired, staged } => {
                out.rewrite_claims.entry(pass).or_default().extend(owners);
                out.rewrite_clear.entry(pass).or_default().extend(clear);
                out.rewrite_retired.extend(retired);
                if !staged.is_empty() { out.rewrite_staged.entry(pass).or_default().extend(staged); }
            }
            other => return Some(other),
        }
        None
    }

    fn record_disposal(out: &mut EraseEvidence, db: [u8; 16], end: u64) -> Result<()> {
        let prior = out.disposed.insert(db, end);
        if progress_step::disposal_end_conflicts(prior.is_some(), prior.map_or(end, |v| v), end) {
            return Err(fault("One member has conflicting disposal ends"));
        }
        Ok(())
    }

    fn fold_disposal_and_frame_record(out: &mut EraseEvidence, record: EraseProgress) -> Result<Option<EraseProgress>> {
        match record {
            EraseProgress::Disposed { db, end } => {
                Self::record_disposal(out, db, end)?;
            }
            EraseProgress::FramesDestroyed { db, through, at_micros } => {
                out.destroyed_frames.insert(db, through);
                out.destroyed_frames_at.entry(db).and_modify(|old| *old = progress_step::max_i64(*old, at_micros)).or_insert(at_micros);
            }
            other => return Ok(Self::fold_held_and_retired_images(out, other)),
        }
        Ok(None)
    }

    fn fold_held_and_retired_images(out: &mut EraseEvidence, record: EraseProgress) -> Option<EraseProgress> {
        match record {
            EraseProgress::FramesHeld { db, held, since_micros } => {
                let found = out.held_frames.entry(db).or_insert((since_micros, held));
                *found = (*found).max((since_micros, held));
            }
            EraseProgress::ImagesRetired { db, keyrings, lower, at_micros, .. } => {
                out.retired_images.entry((db, keyrings)).and_modify(|old| *old = progress_step::max_i64(*old, lower)).or_insert(lower);
                out.retired_images_at.entry((db, keyrings)).and_modify(|old| *old = progress_step::max_i64(*old, at_micros)).or_insert(at_micros);
            }
            other => return Some(other),
        }
        None
    }

    fn fold_walk_and_audit_record(out: &mut EraseEvidence, record: EraseProgress) {
        match record {
            EraseProgress::Walked { db, newest, held, knew, answers } => {
                out.walks.entry(Uuid::from_bytes(db)).or_default().insert(Walk { newest, held, knew, answers });
            }
            EraseProgress::RootOwed { db, at, root } => {
                out.owed_roots.entry(Uuid::from_bytes(db)).or_default().insert((at, root));
            }
            EraseProgress::RootsJudged { db, roots, at_micros } => {
                let judged = out.judged_roots.entry(Uuid::from_bytes(db)).or_default();
                Self::judge_roots(judged, roots, at_micros);
            }
            other => Self::fold_search_and_audit(out, other),
        }
    }

    fn judge_roots(judged: &mut BTreeMap<(u64, [u8; 32]), i64>, roots: BTreeSet<(u64, [u8; 32])>, at_micros: i64) {
        for root in roots {
            judged.entry(root).and_modify(|old| *old = progress_step::max_i64(*old, at_micros)).or_insert(at_micros);
        }
    }

    fn fold_search_and_audit(out: &mut EraseEvidence, record: EraseProgress) {
        match record {
            EraseProgress::Searched { through } => { out.searched = Some(progress_step::search_end(out.searched, through)); }
            EraseProgress::NothingLeftToSearch { .. } => { out.nothing_left_to_search = true; }
            EraseProgress::AuditFailed { pass, .. } => { out.audits.record_failed(pass); }
            EraseProgress::Landed { .. } | EraseProgress::Judged { .. } | EraseProgress::Covered { .. }
            | EraseProgress::Audited { .. } | EraseProgress::AuditedBatch { .. } | EraseProgress::Swept { .. }
            | EraseProgress::Settled { .. } | EraseProgress::SwapIntent { .. } | EraseProgress::RecoveryInStep { .. }
            | EraseProgress::RouterRetired { .. } | EraseProgress::RewriteClaimed { .. } | EraseProgress::Disposed { .. }
            | EraseProgress::FramesDestroyed { .. } | EraseProgress::FramesHeld { .. } | EraseProgress::ImagesRetired { .. }
            | EraseProgress::Walked { .. } | EraseProgress::RootOwed { .. } | EraseProgress::RootsJudged { .. } => {}
        }
    }

    fn fold_evidence_record(out: &mut EraseEvidence, position: u64, digest: [u8; 32], record: EraseProgress) -> Result<()> {
        Self::record_physical_review(out, position, digest, &record);
        let Some(record) = Self::fold_work_record(out, record) else { return Ok(()) };
        let Some(record) = Self::fold_ring_and_claim_record(out, record)? else { return Ok(()) };
        let Some(record) = Self::fold_disposal_and_frame_record(out, record)? else { return Ok(()) };
        Self::fold_walk_and_audit_record(out, record);
        Ok(())
    }

    /// Every fact the erase job recorded for `(issuer, position)`, from one verified read.
    pub async fn evidence(&self, issuer: Uuid, position: u64) -> Result<EraseEvidence> {
        let mut out = EraseEvidence::default();
        for (digest, record) in self.open_records(issuer, position).await? {
            Self::fold_evidence_record(&mut out, position, digest, record)?;
        }
        // The records come in the order of their digests, so the walks are judged after the last one.
        let to_answer: Vec<_> = out.to_answer().into_iter().collect();
        out.walks.retain(|_, walks| {
            walks.retain(|walk| answers_each(&to_answer, &walk.answers.iter().copied().collect::<Vec<_>>()));
            !walks.is_empty()
        });
        Ok(out)
    }

    /// Every object digest the audit of `(issuer, position)` read clean, from verified audit facts and batches.
    pub async fn audited(&self, issuer: Uuid, position: u64) -> Result<BTreeSet<String>> {
        let mut out = BTreeSet::new();
        for record in self.read_all(issuer, position).await? {
            match record {
                EraseProgress::Audited { object } => { out.insert(object); }
                EraseProgress::AuditedBatch { objects } => { out.extend(objects); }
                _ => {}
            }
        }
        Ok(out)
    }

    /// Whether verified audit progress for `(issuer, position)` records `object_digest` as clean.
    #[cfg(test)]
    pub async fn is_audited(&self, issuer: Uuid, position: u64, object_digest: &str) -> Result<bool> {
        Ok(self.audited(issuer, position).await?.contains(object_digest))
    }

    /// The landings of punctures for `(issuer, position)` that no witness has judged yet, built
    /// strictly from opened [`EraseProgress::Landed`] minus [`EraseProgress::Judged`] units.
    pub async fn unjudged(&self, issuer: Uuid, position: u64) -> Result<Vec<String>> {
        let mut landed = BTreeSet::new();
        let mut judged = BTreeSet::new();
        for record in self.read_all(issuer, position).await? {
            Self::note_landing(record, &mut landed, &mut judged);
        }
        Ok(landed.difference(&judged).cloned().collect())
    }

    fn note_landing(record: EraseProgress, landed: &mut BTreeSet<String>, judged: &mut BTreeSet<String>) {
        match record {
            EraseProgress::Landed { landing } => { landed.insert(landing); }
            EraseProgress::Judged { landing } => { judged.insert(landing); }
            EraseProgress::Covered { .. } | EraseProgress::Audited { .. } | EraseProgress::AuditedBatch { .. } | EraseProgress::Swept { .. }
            | EraseProgress::Settled { .. } | EraseProgress::SwapIntent { .. } | EraseProgress::RecoveryInStep { .. }
            | EraseProgress::RouterRetired { .. }
            | EraseProgress::RewriteClaimed { .. }
            | EraseProgress::FramesDestroyed { .. }
            | EraseProgress::FramesHeld { .. }
            | EraseProgress::ImagesRetired { .. }
            | EraseProgress::Walked { .. }
            | EraseProgress::RootOwed { .. }
            | EraseProgress::RootsJudged { .. }
            | EraseProgress::Searched { .. }
            | EraseProgress::NothingLeftToSearch { .. }
            | EraseProgress::AuditFailed { .. }
            | EraseProgress::Disposed { .. } => {}
        }
    }
}

fn parse_progress_digest(prefix: &str, key: &ObjectKey) -> Result<[u8; 32]> {
    let Some(tail) = key.as_str().strip_prefix(prefix).and_then(|rest| rest.strip_prefix('/')) else {
        return Err(fault(format!("Unexpected erase-progress key {}", key.as_str())));
    };
    if tail.contains('/') {
        return Err(fault(format!("Unexpected extra segment in erase-progress key {}", key.as_str())));
    }
    parse_hex_bytes(tail).ok_or_else(|| fault(format!("Erase-progress key {} has a malformed value digest", key.as_str())))
}

fn verify_and_decode(key: &ObjectKey, expected_digest: [u8; 32], bytes: &[u8]) -> Result<EraseProgress> {
    let actual: [u8; 32] = Sha256::digest(bytes).into();
    if actual != expected_digest {
        return Err(fault(format!("Erase-progress unit {} digest does not match its value", key.as_str())));
    }
    let bytes = rtdb_storage_encoding::format_tag::body(PROGRESS, bytes)
        .ok_or_else(|| fault(format!("Erase-progress unit {} has another format version", key.as_str())))?;
    rtdb_storage_encoding::cbor_record::decode(bytes).map_err(fault)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_keys::names::LineageId;
    use rtdb_keys::keyrings::PublicationKeys;
    use rtdb_unit_store::{publication::UploadTag, unit_store::UnitStore};

    use super::*;

    /// The provider leaf under a unit store opened at the storage root.
    struct Raw(Arc<rtdb_blob::memory::MemoryBlobStore>);

    impl Raw {
        fn at(key: &ObjectKey) -> ObjectKey { ObjectKey::new(rtdb_unit_contract::FamilySpace::Unit.prefix()).unwrap().join(key).unwrap() }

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
        let (opened, _) = blob.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &rtdb_unit_contract::StorageRoot::root()).unwrap();
        let keyrings = rtdb_keys::memory::memory_keyrings(Arc::new(rtdb_keys::memory::ManualLeaseClock::default())).unwrap();
        let (units, _) = UnitStore::open_provider(&std::env::temp_dir(), opened, keyrings, rtdb_unit_store::unit_store::PlaintextTier::Off).unwrap();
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
    fn fresh_progress_neither_claims_an_audit_nor_answers_a_writer() {
        let audits = Audits::default();
        assert_eq!(audits.passed_at(), None);
        assert!(!audits.passed());
        assert!(!audits.passed_under(&[0; 32]));
        assert!(audits.failures().is_empty());
        assert!(!audits.owed_after(&[]));
        assert!(audits.owed_after(&[[0; 16]]));

        let empty = RewriteWork::default();
        let work = RewriteWork { patched: 1, punctured: 2, sketch_pages: 3, index_sections: 4, lost: false };
        assert!(!empty.wrote());
        assert_eq!(empty.add(work), work);
        assert_eq!(work.add(empty), work);
    }

    #[test]
    fn only_an_audit_that_began_after_a_failure_or_a_rewrite_answers_it() {
        let [first, second, third] = [[1; 16], [2; 16], [3; 16]];
        let mut evidence = EraseEvidence::default();
        assert!(!evidence.audit_owed(), "nothing was written and nothing failed");
        let passing = |evidence: &mut EraseEvidence, answers: BTreeSet<[u8; 16]>| {
            evidence.audits.record_passed(5, None, &answers.into_iter().collect::<Vec<_>>());
        };
        let answers = evidence.answered_by(first);
        passing(&mut evidence, answers);
        // Two later passes start from the same evidence. The second fails after the third began.
        let begun = evidence.answered_by(third);
        evidence.audits.record_failed(second);
        assert!(evidence.audits.still_reached() && evidence.audit_owed());
        passing(&mut evidence, begun);
        assert!(evidence.audits.still_reached(), "the audit that passed began before the failure was recorded");
        let answers = evidence.answered_by([4; 16]);
        passing(&mut evidence, answers);
        assert!(!evidence.audit_owed());
        evidence.audits.record_failed([5; 16]);
        assert!(evidence.audits.still_reached(), "a second failure is another record");
        let answers = evidence.answered_by([6; 16]);
        passing(&mut evidence, answers);

        evidence.swept_by_pass.insert([7; 16], RewriteWork::default());
        assert!(!evidence.audit_owed(), "a pass that changed nothing needs no audit");
        evidence.swept_by_pass.insert([8; 16], RewriteWork { patched: 1, ..Default::default() });
        assert!(evidence.audit_owed() && !evidence.audits.still_reached(), "a pass wrote, and stopped before its audit");
    }

    #[test]
    fn what_a_passed_audit_proved_counts_only_while_every_failure_has_an_answer() {
        let (mask, db) = ([7; 32], Uuid::from_u128(1));
        let mut evidence = EraseEvidence { disposed: [(*db.as_bytes(), 4)].into(), ..EraseEvidence::default() };
        evidence.audits.record_passed(25, Some(mask), &[]);
        let read = |evidence: &EraseEvidence| (
            evidence.audits.passed(), evidence.audits.passed_under(&mask), evidence.audited_under(&mask),
            evidence.audits.passed_at(), evidence.frames_destroyed_at(db), evidence.images_retired_at(db),
        );
        let proved = |at| (true, true, true, Some(at), Some(at), Some(at));
        assert_eq!(read(&evidence), proved(25));
        assert!(!evidence.audits.passed_under(&[8; 32]));

        evidence.audits.record_failed([2; 16]);
        assert_eq!(read(&evidence), (false, false, false, None, None, None));
        let answers = evidence.answered_by([3; 16]);
        evidence.audits.record_passed(30, Some(mask), &answers.into_iter().collect::<Vec<_>>());
        assert_eq!(read(&evidence), proved(30), "the date of the audit from before the failure does not come back");
        assert_eq!(evidence.audits.failures(), &[[2; 16]], "the failure stays recorded");

        let (mut family, mut member) = (evidence.audits.clone(), Audits::default());
        member.record_passed(40, Some(mask), &[]);
        family.settle_with(&member);
        assert_eq!(family.passed_at(), Some(40));
        member.record_failed([4; 16]);
        family.settle_with(&member);
        assert_eq!(family.passed_at(), None);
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
        let settled = |evidence: &EraseEvidence| evidence.retired_routers(owner, Version(20), [left, right]);
        assert_eq!(settled(&evidence), None);
        evidence.router_retirements.insert(good_right);
        assert_eq!(settled(&evidence), Some(BTreeSet::from([good_left, good_right])));
    }

    #[test]
    fn progress_preserves_first_failure_and_inclusive_bounds() {
        assert_eq!(closing_step::collect_close::<u8, _>(Some(1), Err(2)), (None, Some(1)));
        assert_eq!(closing_step::collect_close(Some(1), Ok(Some(3))), (Some(3), Some(1)));
        assert_eq!(closing_step::collect_close::<u8, _>(None, Err(2)), (None, Some(2)));
        assert!(progress_step::included_generation(7, 7));
        assert!(!progress_step::included_generation(8, 7));
        assert_eq!(progress_step::search_end(None, 4), 4);
        assert_eq!(progress_step::search_end(Some(5), 4), 5);
    }

    #[test]
    fn the_recovery_region_settles_only_once_a_pass_confirms_every_keyring_recorded() {
        let ring = |byte: u8| KeyringId { lineage: LineageId([byte; 16]), keyring: [byte; 16] };
        let mut evidence = EraseEvidence::default();
        assert!(evidence.recovery_settled(), "an erase that punctured nothing holds no regional copy");

        evidence.keyrings.insert(ring(1));
        assert!(!evidence.recovery_settled(), "a punctured keyring's recovery copy is owed");
        evidence.recovery_in_step.insert(evidence.keyrings_digest(), 100);
        assert!(evidence.recovery_settled());

        evidence.keyrings.insert(ring(2));
        assert!(!evidence.recovery_settled(), "a keyring a later pass records reopens the recovery region");
        evidence.recovery_in_step.insert(evidence.keyrings_digest(), 100);
        assert!(evidence.recovery_settled());
    }

    #[tokio::test]
    async fn two_disposal_ends_for_one_member_refuse_the_fold() {
        let (_, units) = sealed_store().await;
        let issuer = Uuid::from_u128(6);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let progress = EraseProgressRecords::new(sealing.as_ref(), "test");
        for end in [40, 41] {
            progress.write(issuer, 4, &EraseProgress::Disposed { db: [3; 16], end }).await.unwrap();
        }
        keys.publish().await.unwrap();
        assert!(EraseProgressRecords::new(&units, "test").evidence(issuer, 4).await.is_err());
    }

    #[tokio::test]
    async fn a_rewrite_claim_attributes_work_only_to_members_it_named() {
        let (_raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(5);
        let (one, two) = ([1; 16], [2; 16]);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let progress = EraseProgressRecords::new(sealing.as_ref(), "test");
        let swept = |pass: [u8; 16], patched| EraseProgress::Swept { pass, patched, punctured: 0, sketch_pages: 0, index_sections: 0, lost: false };
        progress.write(issuer, 9, &EraseProgress::RewriteClaimed { pass: [7; 16], owners: BTreeSet::from([one, two]), clear: BTreeSet::new(), retired: BTreeSet::new(), staged: BTreeSet::new() }).await.unwrap();
        progress.write(issuer, 9, &swept([7; 16], 3)).await.unwrap();
        progress.write(issuer, 9, &EraseProgress::RewriteClaimed { pass: [8; 16], owners: BTreeSet::from([one]), clear: BTreeSet::new(), retired: BTreeSet::new(), staged: BTreeSet::new() }).await.unwrap();
        progress.write(issuer, 9, &swept([6; 16], 100)).await.unwrap();
        keys.publish().await.unwrap();

        let evidence = EraseProgressRecords::new(units.as_ref(), "test").evidence(issuer, 9).await.unwrap();
        let members = BTreeSet::from([one, two]);
        assert_eq!(evidence.claimed_members(), members);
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
            staged: BTreeSet::from([[2; 16]]),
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
        assert_eq!(evidence.claimed_members(), BTreeSet::from([[1; 16], [2; 16], [3; 16]]));

        #[derive(Serialize)]
        enum Older { RewriteClaimed { pass: [u8; 16], owners: BTreeSet<[u8; 16]> } }
        let older = Older::RewriteClaimed { pass: [8; 16], owners: BTreeSet::from([[1; 16]]) };
        let mut bytes = PROGRESS.to_vec();
        ciborium::into_writer(&older, &mut bytes).unwrap();
        let decoded: EraseProgress = ciborium::from_reader(&bytes[PROGRESS.len()..]).unwrap();
        let windowless = EraseProgress::RewriteClaimed { pass: [8; 16], owners: BTreeSet::from([[1; 16]]), clear: BTreeSet::new(), retired: BTreeSet::new(), staged: BTreeSet::new() };
        assert_eq!(decoded, windowless);
        assert_eq!(canonical_bytes(&windowless).unwrap().0, bytes, "an empty window adds nothing to the record");
    }

    #[test]
    fn a_progress_record_of_another_version_is_refused() {
        let key = ObjectKey::new("erase-progress").unwrap();
        let (bytes, digest) = canonical_bytes(&EraseProgress::Landed { landing: "a".into() }).unwrap();
        assert!(verify_and_decode(&key, digest, &bytes).is_ok());
        let untagged = &bytes[PROGRESS.len()..];
        for other in [untagged.to_vec(), [b"rtdb/erase-progress/v2\0".as_slice(), untagged].concat()] {
            let digest = Sha256::digest(&other).into();
            assert_eq!(verify_and_decode(&key, digest, &other).unwrap_err().code, crate::errors::ERASE_PROGRESS);
        }
    }

    #[test]
    fn retired_progress_cannot_supply_a_rewrite_or_settlement_fact() {
        #[derive(Serialize)]
        enum RetiredProgress {
            PurgeLogged { database: [u8; 16], pass: [u8; 16], at: u64 },
            PurgeCheckpointed { database: [u8; 16], pass: [u8; 16], at: u64 },
            RewriteClaimed {
                pass: [u8; 16],
                owners: BTreeSet<[u8; 16]>,
                checkpointed: BTreeSet<[u8; 16]>,
            },
        }

        let database = [1; 16];
        let pass = [7; 16];
        let key = ObjectKey::new("erase-progress").unwrap();
        for record in [
            RetiredProgress::PurgeLogged { database, pass, at: 40 },
            RetiredProgress::PurgeCheckpointed { database, pass, at: 40 },
            RetiredProgress::RewriteClaimed {
                pass, owners: BTreeSet::from([database]), checkpointed: BTreeSet::from([database]),
            },
            RetiredProgress::RewriteClaimed {
                pass, owners: BTreeSet::from([database]), checkpointed: BTreeSet::new(),
            },
        ] {
            let mut bytes = PROGRESS.to_vec();
            ciborium::into_writer(&record, &mut bytes).unwrap();
            let digest = Sha256::digest(&bytes).into();
            assert_eq!(verify_and_decode(&key, digest, &bytes).unwrap_err().code, crate::errors::ERASE_PROGRESS);
        }
    }

    #[test]
    fn current_and_interrupted_slots_lead_even_across_wrap_without_duplicating_work() {
        for width in 0..=17 {
            let original: Vec<_> = (0..width).collect();
            for turn in (0..36).chain([u64::MAX - 1, u64::MAX]) {
                let mut order = original.clone();
                prioritize_review(&mut order, turn);
                if width > 0 {
                    assert_eq!(order[0], turn % width);
                    assert!(order.iter().take(2).any(|&item| item == turn.wrapping_sub(1) % width));
                }
                order.sort_unstable();
                assert_eq!(order, original);
            }
        }
    }

    #[tokio::test]
    async fn two_missing_rings_do_not_starve_a_later_registered_close() {
        use rtdb_keys::keyrings::{LeafPuncture, ObjectErasure};
        let (_, units) = sealed_store().await;
        let issuer = Uuid::from_u128(3);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let object = ObjectKey::new("~objects/a/tail").unwrap();
        let seal = keys.assign(&object).await.unwrap().seal;
        let missing = |id| KeyringId { lineage: LineageId([0; 16]), keyring: [id; 16] };
        let generation = NonZeroU64::new(15).unwrap();
        EraseProgressRecords::new(&sealing, "test").write(issuer, 1, &EraseProgress::SwapIntent {
            pass: [1; 16], attempt: [2; 16], send_until: generation, rings: [missing(1), missing(2), seal.ring()].into(),
        }).await.unwrap();
        keys.publish().await.unwrap();
        let records = EraseProgressRecords::new(&units, "test");
        assert!(missing(2) < seal.ring());
        for _ in 0..2 {
            let evidence = records.evidence(issuer, 1).await.unwrap();
            assert!(evidence.settle_keyrings(&units, 1).await.is_err());
            assert!(!evidence.reader_leases_expired(i64::MAX));
            let edits = [ObjectErasure::puncture(object.clone(), seal, LeafPuncture::page(0))];
            assert!(units.erase(seal.ring(), generation, &edits).await.is_err());
        }
    }

    #[tokio::test]
    async fn a_partial_fence_cannot_start_the_reader_wait_and_reopening_recovers_the_first_floor() {
        use rtdb_keys::keyrings::{LeafPuncture, ObjectErasure};
        let (_raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(1);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let object = ObjectKey::new("~objects/a/0").unwrap();
        let seal = keys.assign(&object).await.unwrap().seal;
        let missing = KeyringId { lineage: LineageId([255; 16]), keyring: [255; 16] };
        let generation = NonZeroU64::new(15).unwrap();
        EraseProgressRecords::new(&sealing, "test").write(issuer, 1, &EraseProgress::SwapIntent {
            pass: [1; 16], attempt: [2; 16], send_until: generation, rings: [seal.ring(), missing].into(),
        }).await.unwrap();
        keys.publish().await.unwrap();
        let read = EraseProgressRecords::new(&units, "test");
        assert!(seal.ring() < missing);
        let first = read.evidence(issuer, 1).await.unwrap();
        assert!(first.settle_keyrings(&units, 1).await.is_err());
        let early = [ObjectErasure::puncture(object.clone(), seal, LeafPuncture::page(0))];
        assert!(units.erase(seal.ring(), generation, &early).await.is_err());
        assert!(read.evidence(issuer, 1).await.unwrap().settle_keyrings(&units, 2).await.is_err());
        let edits = [ObjectErasure::puncture(object, seal, LeafPuncture::Whole)];
        assert!(units.erase(seal.ring(), generation, &edits).await.is_err());
        assert!(read.evidence(issuer, 1).await.unwrap().close_swaps(&units, u64::MAX).await.is_err());
        let reopened = read.evidence(issuer, 1).await.unwrap();
        assert!(!reopened.reader_leases_expired(i64::MAX));
        units.keys().retire(missing).await.unwrap();
        assert!(reopened.settle_keyrings(&units, 1).await.unwrap());
        let mut changed = reopened;
        changed.keyrings.remove(&missing);
        assert!(changed.settle_keyrings(&units, 0).await.is_err());
        assert!(!read.evidence(issuer, 1).await.unwrap().recovery_settled());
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
        let intent = |attempt, until| EraseProgress::SwapIntent {
            pass: [7; 16], attempt: [attempt; 16], send_until: NonZeroU64::new(until).unwrap(),
            rings: BTreeSet::from([KeyringId { lineage: LineageId([3; 16]), keyring: [4; 16] }]),
        };
        writer.write(issuer, 7, &intent(9, 50)).await.unwrap();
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
            .write(issuer, 7, &EraseProgress::RecoveryInStep { keyrings: evidence.keyrings_digest(), lease_until: 100 }).await.unwrap();
        keys.publish().await.unwrap();
        let recovered = reader.evidence(issuer, 7).await.unwrap();
        assert!(recovered.recovery_settled());
        assert!(!recovered.reader_leases_expired(99));
        assert!(recovered.reader_leases_expired(100));
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        EraseProgressRecords::new(sealing.as_ref(), "test").write(issuer, 7, &EraseProgress::ImagesRetired {
            db: *issuer.as_bytes(), through: 7, inventory: [8; 32], keyrings: recovered.keyrings_digest(), lower: 100, at_micros: 101,
        }).await.unwrap();
        keys.publish().await.unwrap();
        let retired = reader.evidence(issuer, 7).await.unwrap();
        assert!(retired.images_retired(issuer));
        assert!(retired.physical_reviews.is_superset(&recovered.physical_reviews));
        assert_eq!(retired.physical_reviews.len(), recovered.physical_reviews.len() + 1);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let writer = EraseProgressRecords::new(sealing.as_ref(), "test");
        writer.write(issuer, 7, &intent(8, 150)).await.unwrap();
        writer.write(issuer, 7, &intent(10, 50)).await.unwrap();
        keys.publish().await.unwrap();
        let reopened = reader.evidence(issuer, 7).await.unwrap();
        assert!(!reopened.recovery_settled());
        assert!(!reopened.images_retired(issuer));
        let ring = KeyringId { lineage: LineageId([3; 16]), keyring: [4; 16] };
        assert_eq!(reopened.attempts.len(), 3);
        assert_eq!(reopened.swap_floors(149)[&ring].get(), 50);
        assert_eq!(reopened.swap_floors(u64::MAX)[&ring].get(), 150);
        let mut completed = reopened;
        completed.swept_by_pass.insert([7; 16], RewriteWork { punctured: 1, ..Default::default() });
        assert!(!completed.recovery_settled());
        assert!(!completed.reader_leases_expired(i64::MAX));
    }

    #[tokio::test]
    async fn two_walks_of_one_database_prove_what_either_does() {
        let (_raw, units) = sealed_store().await;
        let (issuer, child) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let writer = EraseProgressRecords::new(sealing.as_ref(), "test");
        for (newest, held) in [(Some(9), (5, [5; 32])), (Some(7), (6, [6; 32]))] {
            writer.write(issuer, 7, &EraseProgress::Walked { db: *issuer.as_bytes(), newest, held: BTreeSet::from([held]), knew: BTreeSet::new(), answers: BTreeSet::new() }).await.unwrap();
        }
        writer.write(issuer, 7, &EraseProgress::Walked { db: *child.as_bytes(), newest: Some(4), held: BTreeSet::new(), knew: BTreeSet::new(), answers: BTreeSet::new() }).await.unwrap();
        writer.write(issuer, 7, &EraseProgress::Walked { db: *child.as_bytes(), newest: None, held: BTreeSet::new(), knew: BTreeSet::new(), answers: BTreeSet::new() }).await.unwrap();
        keys.publish().await.unwrap();

        let walks = EraseProgressRecords::new(units.as_ref(), "test").evidence(issuer, 7).await.unwrap().walks;
        let walk = |newest, held: (u64, [u8; 32])| Walk { newest: Some(newest), held: BTreeSet::from([held]), ..Walk::default() };
        assert_eq!(walks[&issuer], BTreeSet::from([walk(9, (5, [5; 32])), walk(7, (6, [6; 32]))]));
        assert!(walks[&child].contains(&Walk::default()), "a database that had published nothing has no bound");
    }

    #[tokio::test]
    async fn an_owed_root_holds_the_receipt_until_an_audit_names_it_or_its_database_is_gone() {
        let (_raw, units) = sealed_store().await;
        let (issuer, child) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let writer = EraseProgressRecords::new(sealing.as_ref(), "test");
        let reader = EraseProgressRecords::new(units.as_ref(), "test");
        let judged = |at| EraseProgress::RootsJudged { db: *issuer.as_bytes(), roots: BTreeSet::from([(at, [9; 32])]), at_micros: 5 };
        writer.write(issuer, 7, &EraseProgress::Covered { db: *issuer.as_bytes(), through: 9 }).await.unwrap();
        keys.publish().await.unwrap();
        assert!(!reader.evidence(issuer, 7).await.unwrap().owes_a_root());

        writer.write(issuer, 7, &EraseProgress::RootOwed { db: *issuer.as_bytes(), at: 9, root: [9; 32] }).await.unwrap();
        writer.write(issuer, 7, &judged(8)).await.unwrap();
        keys.publish().await.unwrap();
        assert!(reader.evidence(issuer, 7).await.unwrap().owes_a_root(), "coverage through its position does not judge a root");

        writer.write(issuer, 7, &judged(9)).await.unwrap();
        writer.write(issuer, 7, &EraseProgress::RootOwed { db: *child.as_bytes(), at: 3, root: [3; 32] }).await.unwrap();
        keys.publish().await.unwrap();
        assert!(reader.evidence(issuer, 7).await.unwrap().owes_a_root(), "a root of another database");
        writer.write(issuer, 7, &EraseProgress::Disposed { db: *child.as_bytes(), end: 5 }).await.unwrap();
        keys.publish().await.unwrap();
        assert!(!reader.evidence(issuer, 7).await.unwrap().owes_a_root());
    }

    #[tokio::test]
    async fn the_newest_root_that_was_searched_by_unit_counts() {
        let (_raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(1);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let writer = EraseProgressRecords::new(sealing.as_ref(), "test");
        let reader = EraseProgressRecords::new(units.as_ref(), "test");
        writer.write(issuer, 7, &EraseProgress::Covered { db: *issuer.as_bytes(), through: 9 }).await.unwrap();
        keys.publish().await.unwrap();
        assert_eq!(reader.evidence(issuer, 7).await.unwrap().searched, None, "coverage is no search");
        for through in [9, 8] { writer.write(issuer, 7, &EraseProgress::Searched { through }).await.unwrap(); }
        keys.publish().await.unwrap();
        assert_eq!(reader.evidence(issuer, 7).await.unwrap().searched, Some(9));

        writer.write(issuer, 8, &EraseProgress::Covered { db: *issuer.as_bytes(), through: 7 }).await.unwrap();
        writer.write(issuer, 8, &EraseProgress::NothingLeftToSearch { relatives: BTreeSet::from([[2; 16]]) }).await.unwrap();
        keys.publish().await.unwrap();
        let ended = reader.evidence(issuer, 8).await.unwrap();
        assert!(ended.nothing_left_to_search && ended.searched.is_none() && ended.disposed.is_empty(), "it is neither a search nor an end");
    }

    #[tokio::test]
    async fn a_walk_proves_nothing_once_a_later_pass_wrote_or_failed() {
        let (_raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(8);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let (writer, reader) = (EraseProgressRecords::new(sealing.as_ref(), "test"), EraseProgressRecords::new(units.as_ref(), "test"));
        let [first, failed, stopped, last] = [[1; 16], [2; 16], [3; 16], [4; 16]];
        let walked = |answers: &[[u8; 16]]| EraseProgress::Walked {
            db: *issuer.as_bytes(), newest: Some(9), held: BTreeSet::new(), knew: BTreeSet::new(), answers: answers.iter().copied().collect(),
        };
        let swept = |pass| EraseProgress::Swept { pass, patched: 1, punctured: 0, sketch_pages: 0, index_sections: 0, lost: false };
        let failure = EraseProgress::AuditFailed { pass: failed, family_mask_digest: [7; 32] };
        for (at, (facts, counts)) in [
            (vec![walked(&[])], true),
            (vec![swept(first), walked(&[first])], true),
            (vec![swept(first), walked(&[first]), failure.clone()], false),
            (vec![swept(first), walked(&[first]), failure.clone(), walked(&[first, failed])], true),
            (vec![swept(first), walked(&[first]), swept(stopped)], false),
            (vec![swept(first), swept(stopped), swept(last), failure, walked(&[first, failed, stopped, last])], true),
        ].into_iter().enumerate() {
            let position = 7 + at as u64;
            for fact in &facts { writer.write(issuer, position, fact).await.unwrap(); }
            keys.publish().await.unwrap();
            let evidence = reader.evidence(issuer, position).await.unwrap();
            assert_eq!(evidence.walks.contains_key(&issuer), counts, "{facts:?}");
            assert!(evidence.walks.values().flatten().all(|walk| evidence.to_answer().is_subset(&walk.answers)));
        }
    }

    #[tokio::test]
    async fn one_sealed_batch_replaces_per_object_audit_records_and_merges_with_older_facts() {
        let (_raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(8);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let writer = EraseProgressRecords::new(sealing.as_ref(), "test");
        let objects: BTreeSet<_> = (0..64)
            .map(|index| audited_name(&ObjectKey::new(format!("~objects/files/{index}")).unwrap()))
            .collect();
        let legacy = audited_name(&ObjectKey::new("~objects/legacy/0").unwrap());
        for object in objects.iter().chain(std::iter::once(&legacy)) {
            writer.write(issuer, 7, &EraseProgress::Audited { object: object.clone() }).await.unwrap();
        }
        let first = objects.first().unwrap();
        for object in [first, &legacy] {
            writer.write(issuer, 8, &EraseProgress::Audited { object: object.clone() }).await.unwrap();
        }
        let batch = EraseProgress::AuditedBatch { objects: objects.clone() };
        writer.write(issuer, 8, &batch).await.unwrap();
        keys.publish().await.unwrap();

        let (retry_keys, retry_sealing) = sealing_handle(&units, issuer).await;
        EraseProgressRecords::new(retry_sealing.as_ref(), "test").write(issuer, 8, &batch).await.unwrap();
        retry_keys.publish().await.unwrap();

        let reader = EraseProgressRecords::new(units.as_ref(), "test");
        assert_eq!(reader.read_all(issuer, 7).await.unwrap().len(), 65);
        let records = reader.read_all(issuer, 8).await.unwrap();
        assert_eq!(records.len(), 3);
        assert!(records.contains(&batch));
        let expected = reader.audited(issuer, 7).await.unwrap();
        assert_eq!(reader.audited(issuer, 8).await.unwrap(), expected);
        assert_eq!(reader.evidence(issuer, 8).await.unwrap().audited, expected);
        assert!(reader.is_audited(issuer, 8, objects.last().unwrap()).await.unwrap());
    }

    /// P6-10-log-hold-reason: the newest finding stands whatever order the store lists them in, and destruction ends it.
    #[tokio::test]
    async fn the_newest_hold_stands_until_the_frames_are_destroyed_and_the_first_coverage_bounds_them() {
        use rtdb_erase_ledger::purge::FramesHeld;

        let (_raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(8);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let writer = EraseProgressRecords::new(sealing.as_ref(), "test");
        let db = *issuer.as_bytes();
        for (since_micros, held) in [(30, FramesHeld::HistoryUnread), (10, FramesHeld::OpenSegment), (20, FramesHeld::KeyTombstone)] {
            writer.write(issuer, 7, &EraseProgress::FramesHeld { db, held, since_micros }).await.unwrap();
        }
        for through in [19, 11] {
            writer.write(issuer, 7, &EraseProgress::Covered { db, through }).await.unwrap();
        }
        keys.publish().await.unwrap();
        let reader = EraseProgressRecords::new(units.as_ref(), "test");
        let evidence = reader.evidence(issuer, 7).await.unwrap();
        assert_eq!(evidence.frames_held(issuer), Some((30, FramesHeld::HistoryUnread)));
        assert!(!evidence.frames_destroyed(issuer), "a finding destroys nothing");
        assert_eq!((evidence.covered[&issuer], evidence.covered_from[&issuer]), (19, 11));

        let (keys, sealing) = sealing_handle(&units, issuer).await;
        EraseProgressRecords::new(sealing.as_ref(), "test").write(issuer, 7, &EraseProgress::FramesDestroyed { db, through: 19, at_micros: 30 }).await.unwrap();
        keys.publish().await.unwrap();
        assert_eq!(reader.evidence(issuer, 7).await.unwrap().frames_held(issuer), None);
    }

    #[tokio::test]
    async fn a_sealed_audit_batch_requires_its_digest_and_closed_fields() {
        #[derive(Serialize)]
        enum UnknownField<'a> {
            AuditedBatch { objects: &'a BTreeSet<String>, extra: bool },
        }

        let (_raw, units) = sealed_store().await;
        let issuer = Uuid::from_u128(8);
        let (keys, sealing) = sealing_handle(&units, issuer).await;
        let writer = EraseProgressRecords::new(sealing.as_ref(), "test");
        let object = audited_name(&ObjectKey::new("~objects/files/0").unwrap());
        let objects = BTreeSet::from([object.clone()]);
        let mut bytes = PROGRESS.to_vec();
        ciborium::into_writer(&UnknownField::AuditedBatch { objects: &objects, extra: true }, &mut bytes).unwrap();
        let authentic_digest = Sha256::digest(&bytes).into();
        let key = writer.record_key(issuer, 9, &authentic_digest).unwrap();
        erase_ledger::put_unit(sealing.as_ref(), key, Bytes::from(bytes)).await.unwrap();

        let expected = EraseProgress::AuditedBatch { objects };
        let (_, digest) = canonical_bytes(&expected).unwrap();
        let different = EraseProgress::AuditedBatch {
            objects: BTreeSet::from([audited_name(&ObjectKey::new("~objects/files/1").unwrap())]),
        };
        let (body, _) = canonical_bytes(&different).unwrap();
        let key = writer.record_key(issuer, 10, &digest).unwrap();
        erase_ledger::put_unit(sealing.as_ref(), key, Bytes::from(body)).await.unwrap();
        keys.publish().await.unwrap();

        let reader = EraseProgressRecords::new(units.as_ref(), "test");
        assert_eq!(reader.evidence(issuer, 9).await.unwrap_err().code, crate::errors::ERASE_PROGRESS);
        assert_eq!(reader.is_audited(issuer, 10, &object).await.unwrap_err().code, crate::errors::ERASE_PROGRESS);
        assert!(writer.write(issuer, 10, &expected).await.is_err());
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
        let extra = ObjectKey::new(format!("{}/{:016x}/not-a-digest/extra", EraseProgressRecords::issuer_prefix("test", issuer).unwrap(), 8u64)).unwrap();
        erase_ledger::put_unit(sealing.as_ref(), extra, Bytes::from_static(b"x")).await.unwrap();
        keys.publish().await.unwrap();

        assert_eq!(records.read_all(issuer, 6).await.unwrap_err().code.name, "rtdb.multi/erase-progress");
        assert_eq!(records.read_all(issuer, 8).await.unwrap_err().code.name, "rtdb.multi/erase-progress");
    }
}
