//! A legal hold's pre-copy (§2.10-H.15.7, H.19 U10, G9): the held copies a hold erase knows before its allocation, committed by
//! ordinary `Xact`s of its coordinator inside the erase's turn, so the erase's own `Xact` carries only the inline delta.
//!
//! A pre-copy is not an erase: it closes nothing, needs no grant scope, and writes only `sys.held` copies (with their index
//! entries and their units' registrations), each at its source row's cell (SHARD-v2 R33, R57 §6), so its participants are the
//! owners of those cells and the coordinator (X11). Each copy is the one the erase's decision would write, under the same
//! deterministic key ([`rtdb_typed::judge::held_copy`]): a re-put is idempotent, and one version yields one copy. What it commits is
//! the hold's existence over the copied versions: an erase that never commits leaves a valid legal hold, released only by a lift.
//!
//! It carries the run's freeze attempt: the run's own freeze admits it as the run's own write (U10). Its receipt key names the
//! run, its instance and its batch, never the copies a decision keeps, so the G9 filter at its own version changes no identity.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::log_record::shard::FreezeAttempt;
use rtdb_typed::{model::Row, submit::{FamilyHoldVersion, Hold, VersionAt}};
use sha2::{Digest, Sha256};

use crate::transact::TxKey;

/// One hold the pre-copied request takes, and the units its erase holds: a copied version carrying any of them is held by it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldBy {
    pub hold: Hold,
    pub units: BTreeSet<Vec<u8>>,
}

/// One pre-copy batch of a hold erase's run (§2.10-H.15.7): never a client's.
#[derive(Clone, Debug)]
pub struct HoldCopyCommit {
    holds: Vec<HeldBy>,
    /// The units the erase's arm closes: a copy keeps exactly the generation units the erase leaves open, as its decision's would.
    closing: BTreeSet<Vec<u8>>,
    plan: [u8; 32],
    attempt: FreezeAttempt,
    copies: Arc<[FamilyHoldVersion]>,
    key: [u8; 32],
}

/// The receipt namespace of every pre-copy, which no client's namespace digests to.
pub fn hold_copy_namespace() -> [u8; 32] { Sha256::digest(b"rtdb/hold-copy-namespace/v1").into() }

impl HoldCopyCommit {
    /// Batch `batch` of the pre-copies of the run frozen under `plan` by `attempt`, taken under the hold instance `instance`.
    pub fn new(
        holds: Vec<HeldBy>, closing: BTreeSet<Vec<u8>>, plan: [u8; 32], attempt: FreezeAttempt, instance: [u8; 16], batch: u32,
        copies: Vec<FamilyHoldVersion>,
    ) -> Self {
        let mut digest = Sha256::new();
        digest.update(b"rtdb/hold-copies/v1\0");
        digest.update(plan);
        digest.update(attempt.coordinator.0.to_be_bytes());
        digest.update(attempt.epoch.to_be_bytes());
        digest.update(attempt.h.to_be_bytes());
        digest.update(instance);
        digest.update(batch.to_be_bytes());
        for held in &holds {
            digest.update((held.hold.id.len() as u64).to_be_bytes());
            digest.update(&held.hold.id);
        }
        for copy in &copies {
            let (table, key, version) = source_of(copy);
            digest.update(copy.database.0);
            for part in [table.as_bytes(), key.as_slice()] {
                digest.update((part.len() as u64).to_be_bytes());
                digest.update(part);
            }
            digest.update(version.system_from.0.to_be_bytes());
            digest.update(version.version.to_be_bytes());
            digest.update(version.ordinal.to_be_bytes());
        }
        Self { holds, closing, plan, attempt, copies: copies.into(), key: digest.finalize().into() }
    }

    /// The same batch keeping only `copies`, under the same receipt key: what the G9 filter at the pre-copy's own version keeps.
    pub fn with_copies(&self, copies: Vec<FamilyHoldVersion>) -> Self {
        Self { copies: copies.into(), ..self.clone() }
    }

    pub fn copies(&self) -> &[FamilyHoldVersion] { &self.copies }

    pub fn plan(&self) -> [u8; 32] { self.plan }

    pub fn attempt(&self) -> FreezeAttempt { self.attempt }

    /// Its receipt key, under [`hold_copy_namespace`]: a retry of the same batch of the same instance names it again.
    pub fn retry(&self) -> TxKey { TxKey { namespace: Some(hold_copy_namespace()), key: self.key.to_vec() } }

    /// The bytes it is admitted with: its copies' source rows and their `sys.held` columns.
    pub fn admission_bytes(&self) -> u64 {
        self.copies.iter().map(|copy| copy.source.row.charged_bytes().saturating_add(256) as u64).fold(0, u64::saturating_add)
    }

    /// The `sys.held` rows it writes: for every copied version and every hold whose units it carries, the copy the erase's own
    /// decision would write, under the same key. A system table's version is never copied, and one version is copied once.
    pub fn copy_rows(&self) -> Vec<Row> {
        let mut seen = BTreeSet::new();
        let mut rows = Vec::new();
        for copy in self.copies.iter() {
            let table = &copy.source.table;
            if table.is_legal_hold() || rtdb_typed::erase::binding::is_system_table(table) {
                continue;
            }
            let (_, key, version) = source_of(copy);
            if !seen.insert((copy.database.0, table.clone(), key, version)) {
                continue;
            }
            for held in self.holds.iter().filter(|held| !copy.source.row.units.is_disjoint(&held.units)) {
                rows.push(rtdb_typed::judge::held_copy(&held.hold, &copy.source, &self.closing, Some(copy.database)));
            }
        }
        rows
    }
}

/// A copied version's source: its table, its row's storage key and its version.
fn source_of(copy: &FamilyHoldVersion) -> (String, Vec<u8>, VersionAt) {
    (copy.source.table.to_string(), copy.source.row.key(), copy.source.version)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// GUESSED fixture: the `FamilyHoldVersion`, `UnitVersion` and `Row` literals.
    fn copy(id: &[u8], units: &[&[u8]], database: u8) -> FamilyHoldVersion {
        FamilyHoldVersion {
            source: rtdb_typed::submit::UnitVersion {
                table: rtdb_typed::model::TableName::try_from("app.items".to_owned()).unwrap(),
                version: VersionAt { system_from: rtdb_value::timestamp::Timestamp(1), version: 3, ordinal: 0 },
                row: Row {
                    id: id.to_vec(), place: b"p".to_vec(), units: units.iter().map(|unit| unit.to_vec()).collect(),
                    valid: rtdb_typed::model::ValidTime::ALWAYS, expires: None, columns: Default::default(),
                },
                origin: 3,
            },
            database: rtdb_value::coord::DatabaseId([database; 16]),
            label_column: None,
            presence: Default::default(),
        }
    }

    fn commit(batch: u32, copies: Vec<FamilyHoldVersion>) -> HoldCopyCommit {
        let held = HeldBy { hold: Hold { id: b"h".to_vec(), at: rtdb_typed::submit::HoldAt::Source }, units: BTreeSet::from([b"u".to_vec()]) };
        let attempt = FreezeAttempt { coordinator: rtdb_format::log_record::shard::ShardId(1), epoch: 2, h: 3 };
        HoldCopyCommit::new(vec![held], BTreeSet::from([b"u".to_vec()]), [7; 32], attempt, [9; 16], batch, copies)
    }

    /// §2.10-H.15.7: a pre-copy's key names its run, instance and batch; the G9 filter keeps it; a copy is the decision's own,
    /// keyed by its writer database, and one version yields one copy.
    #[test]
    fn a_pre_copy_writes_the_decisions_copy_once_under_a_stable_key() {
        let first = commit(0, vec![copy(b"a", &[b"u"], 1), copy(b"a", &[b"u"], 1), copy(b"b", &[b"v"], 1)]);
        assert_eq!(first.retry(), commit(0, vec![copy(b"a", &[b"u"], 1), copy(b"a", &[b"u"], 1), copy(b"b", &[b"v"], 1)]).retry());
        assert_ne!(first.retry(), commit(1, first.copies().to_vec()).retry(), "each batch names its own receipt");
        assert_eq!(first.with_copies(Vec::new()).retry(), first.retry(), "the G9 filter changes no identity");
        assert_eq!(first.retry().namespace, Some(hold_copy_namespace()));
        let rows = first.copy_rows();
        assert_eq!(rows.len(), 1, "one held version, one copy; a version the hold does not hold is not copied");
        let hold = Hold { id: b"h".to_vec(), at: rtdb_typed::submit::HoldAt::Source };
        let expected = rtdb_typed::judge::held_copy(&hold, &copy(b"a", &[b"u"], 1).source, &BTreeSet::from([b"u".to_vec()]),
            Some(rtdb_value::coord::DatabaseId([1; 16])));
        assert_eq!(rows[0], expected, "the pre-copy writes the decision's own copy under its deterministic key");
        // H.19 G9: a copy at p survives every erase ordered after p: it carries the hold's unit, never the subject unit closed.
        assert!(rows[0].units.contains(&rtdb_typed::erase::hold_unit(b"h")) && !rows[0].units.contains(&b"u".to_vec()));
        assert_ne!(commit(0, vec![copy(b"a", &[b"u"], 2)]).copy_rows()[0].id, expected.id, "the writer database keys the copy");
    }
}
