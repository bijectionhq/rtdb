//! What the erases of this database hide. A hosted writer reads it from its erase ledger. An embedded database has no ledger,
//! so its engine keeps it beside the head and every checkpoint image carries it.
use std::collections::BTreeMap;

use rtdb_catalog::OwedNotice;
use rtdb_fold_core::erasure::{EraseMark, ErasedSubjects, LineageErasures};
use rtdb_storage_encoding::id::{Iid, TableRef};
use rtdb_value::timestamp::Timestamp;
use serde::{Deserialize, Serialize};

use crate::fold_step::{self, EraseImage};

/// One erase: the rows that it ended, each through its event, the versions that it named one by one, and the units that it
/// closed. It names rows and units by their digests alone.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Erased {
    time: Timestamp,
    due: Timestamp,
    rows: Vec<(TableRef, Iid, u64)>,
    versions: Vec<(TableRef, Iid, EraseMark)>,
    units: Vec<[u8; 32]>,
}

impl Erased {
    pub fn of(notice: &OwedNotice) -> Self {
        Self {
            time: notice.t_e(), due: notice.erase_by(), rows: notice.erased().to_vec(), versions: notice.versions().to_vec(),
            units: notice.units().to_vec(),
        }
    }

    /// The tables whose rows it reached.
    pub fn tables(&self) -> impl Iterator<Item = &TableRef> {
        self.rows.iter().map(|(table, ..)| table).chain(self.versions.iter().map(|(table, ..)| table))
    }

    /// Below the retained floor only closed units can still affect later versions.
    pub fn in_image(&self, position: u64, floor: u64) -> Option<Self> {
        match fold_step::erase_image(position, floor, self.units.len()) {
            EraseImage::Full => Some(self.clone()),
            EraseImage::UnitsOnly => Some(Self {
                time: self.time, due: self.due, rows: Vec::new(), versions: Vec::new(), units: self.units.clone(),
            }),
            EraseImage::Omit => None,
        }
    }

    /// Adds the erase that `issuer`, whose own history `masks` serve, decided at `position`. It is the newest one.
    pub fn mask(&self, masks: &mut LineageErasures, issuer: [u8; 16], position: u64) {
        let mut subjects = ErasedSubjects { t_e: self.time, version: position, tables: BTreeMap::new(), versions: BTreeMap::new() };
        for (table, iid, ordinal) in &self.rows {
            subjects.tables.entry(table.clone()).or_default().insert(*iid, *ordinal);
        }
        for (table, iid, version) in &self.versions {
            subjects.versions.entry(table.clone()).or_default().entry(*iid).or_default().insert(*version);
        }
        masks.record_boundaries(issuer, &subjects);
        // One turn decides and answers, so no write that was admitted before the erase is still on its way.
        masks.record_inflight_until(self.time, self.time);
        masks.close_units(self.units.iter().copied(), self.time);
        masks.due_units(self.units.iter().copied(), self.due);
        masks.read_own_through(Some(position));
    }
}
