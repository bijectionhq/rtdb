//! Pins, exports and backups at a time in the history window.
//!
//! A pin is a folded, named hold on a time in this database's own history: it keeps the history floor and the
//! compaction horizon at or below its time until it is released or expires, at most [`MAX_HISTORY_WINDOW`](rtdb_index::fold_meta::MAX_HISTORY_WINDOW) after it.
//! What it keeps stays in the database's own files, so erasure reaches it as it reaches any other history.
//! A fork or restore at a pin's time is restorable for as long as the pin holds.
//!
//! An export is a read lease on the database's current files as of a pin, never a copy: it names the files, the pin's
//! time, the definitions then, the keyrings its files are sealed under and the erase position it was taken at, and a reader applies the
//! database's erase mask from that position. A file that compaction or an erasure rewrite supersedes is not kept for
//! the export, whose reads then refuse `rtdb/export-superseded` until the control plane exports again. An export is
//! never a durable copy outside the domain, which would escape erasure.
//! A backup is a pin and an export of it, taken on whatever cadence the control plane schedules.

use std::collections::BTreeSet;

use rtdb_format::db_log::Record;
use rtdb_index::fold_meta::{BranchTable, FoldMetaEffect, HeldPin};
use rtdb_types::{
    Anomaly, AnomalyCategory, Result, TableRef, Timestamp,
    kernel::{DatabaseId, KeyringId, ObjectName, ObjectRef},
    rtdb_v1::Basis,
};
use uuid::Uuid;

use super::{MultiDatabase, fork::basis_retired};

/// What an export of a pin reads: the database's files current at `head`, read as of `cap` when the pin's time is
/// below the head, the table definitions current at the pin's time, the keyrings the files are sealed under, and the
/// newest erase position in force at export, from which a reader applies the erase mask.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExportManifest {
    pub source: Uuid,
    pub pin: String,
    pub head: u64,
    pub cap: Option<Timestamp>,
    pub definitions: Vec<(TableRef, BranchTable)>,
    pub files: Vec<ObjectRef>,
    pub keyrings: Vec<KeyringId>,
    pub erased_through: Option<u64>,
}

impl MultiDatabase {
    /// Pins this database's history from `time` under `name` until `expires`. A repeat with the same name and time
    /// keeps the later expiry.
    /// Refuses `basis-retired` below [`MultiDatabase::restorable_range`] or past the head, `PIN_OUT_OF_WINDOW` for an
    /// expiry not after `time` or beyond [`MAX_HISTORY_WINDOW`](rtdb_index::fold_meta::MAX_HISTORY_WINDOW) of it, `rtdb/pin-conflict` for a name held at another
    /// time, and `Overloaded{pins}` once the database's pin quota is full.
    pub async fn pin_time(&mut self, name: &str, time: Timestamp, expires: Timestamp) -> Result<HeldPin> {
        self.pin_from(name, time, expires, None).await
    }

    async fn pin_from(&mut self, name: &str, time: Timestamp, expires: Timestamp, after: Option<u64>) -> Result<HeldPin> {
        Box::pin(async move {
            self.refresh().await?;
            let writer_epoch = self.authority()?;
            let range = self.restorable_range().await?;
            if time < range.from || time > range.through {
                return Err(basis_retired());
            }
            let effect = FoldMetaEffect::Pin { name: name.to_owned(), time, expires, at: None, after };
            let pinned = self.state().transactions.head().meta.apply(effect)?;
            let held = pinned.pin(name).ok_or_else(|| Anomaly::incorrect("rtdb/pin-expiry", "The pin would expire before it is held"))?;
            self.append_control(writer_epoch, Record::HistoryPin { name: name.to_owned(), time: time.0, expires: held.expires.0, after }).await?;
            Ok(held)
        }).await
    }

    /// Releases the pin `name`, letting the floor and the horizon rise past it; releasing a pin that is not held
    /// changes nothing.
    pub async fn release_pin(&mut self, name: &str) -> Result<()> {
        Box::pin(async move {
            self.refresh().await?;
            if self.live_pin(&self.state().transactions.head().meta, name).is_none() {
                return Ok(());
            }
            let writer_epoch = self.authority()?;
            self.append_control(writer_epoch, Record::HistoryPinReleased { name: name.to_owned() }).await
        }).await
    }

    /// The manifest of an export of the pin `name`; refuses `rtdb/pin-unknown` when no such pin holds.
    pub async fn export_pin(&self, name: &str) -> Result<ExportManifest> {
        let head = self.state().transactions.head().clone();
        let pin = self.live_pin(&head.meta, name).ok_or_else(pin_unknown)?;
        let through = head.meta.head().system_time;
        let cap = (pin.time < through).then_some(pin.time);
        let definitions = head.meta.tables_at(pin.time).map(|(table, definition)| (table.clone(), definition.clone())).collect();
        let mut files = Vec::new();
        let mut keyrings = BTreeSet::new();
        let mut erased_through = None;
        for table in head.catalog.tables().cloned().collect::<Vec<_>>() {
            let tries = head.catalog.tries(&table).await?;
            files.extend(tries.files().iter().map(|file| file.object));
            keyrings.extend(tries.descriptors().iter().flat_map(|descriptor| descriptor.sealed_objects().filter_map(|(_, seal)| seal.map(|seal| seal.ring()))));
            erased_through = erased_through.max(head.catalog.last_erase(&table).map(|erase| erase.0));
        }
        Ok(ExportManifest {
            source: self.options.database, pin: name.to_owned(), head: head.meta.head().basis.position(), cap, definitions, files,
            keyrings: keyrings.into_iter().collect(), erased_through,
        })
    }

    /// Admits a read of the export `ticket` names: its pin still holds and every file it names is still current.
    /// Refuses `rtdb/pin-unknown` once the pin is released or expired, and `rtdb/export-superseded` (retryable) once
    /// compaction or an erasure rewrite has superseded a file it names, so that the control plane exports again.
    pub async fn open_export(&self, ticket: &[u8]) -> Result<ExportManifest> {
        let manifest = ExportManifest::from_ticket(ticket)?;
        let head = self.state().transactions.head().clone();
        if manifest.source != self.options.database || self.live_pin(&head.meta, &manifest.pin).is_none() {
            return Err(pin_unknown());
        }
        let mut current = BTreeSet::new();
        for table in head.catalog.tables().cloned().collect::<Vec<_>>() {
            current.extend(head.catalog.tries(&table).await?.files().iter().map(|file| (file.object.name, file.object.digest)));
        }
        if manifest.files.iter().any(|file| !current.contains(&(file.name, file.digest))) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/export-superseded",
                "A file the export reads has been superseded; export the pin again"));
        }
        Ok(manifest)
    }

    /// The system time of this database's batch at `basis`; refuses `basis-retired` for a basis of another
    /// database id or past the head.
    pub async fn basis_time(&self, basis: Basis) -> Result<Timestamp> {
        let head = self.state().transactions.head().clone();
        if basis.database_id() != self.database_id() || basis.position() > head.cut().basis.position() {
            return Err(basis_retired());
        }
        crate::head::batch_time(&head, &self.buffers, basis.position()).await
    }

    /// Holds this database's history from the batch at `after` until `until`, for a change-feed consumer: a pin named
    /// `name`, which expires as any pin does once the folded keeper-witnessed lower bound reaches `until`.
    /// Returns the cut of the hold's record, after `after`; a repeat with the same name and `after` returns that same
    /// cut and appends nothing, so a retried hold is idempotent.
    /// Refuses as [`MultiDatabase::pin_time`] does, and `rtdb/pin-conflict` for a name held from another `after`, matched
    /// exactly rather than by the cursor's batch time.
    pub async fn hold_feed(&mut self, name: &str, after: u64, until: Timestamp) -> Result<rtdb_index::head::Cut> {
        self.refresh().await?;
        let time = self.basis_time(Basis::new(self.database_id(), after)).await?;
        let held = match self.head().meta.pin(name) {
            Some(held) if held.after != Some(after) => {
                return Err(Anomaly::incorrect(rtdb_types::PIN_CONFLICT, "The hold id names a hold from another cursor")
                    .with_context("pin", name.into()));
            }
            Some(held) => held,
            None => {
                self.pin_from(name, time, until, Some(after)).await?;
                self.head().meta.pin(name).ok_or_else(pin_unknown)?
            }
        };
        let at = held.at.ok_or_else(|| Anomaly::fault("rtdb/pin-position", "A logged pin carries its record's position"))?;
        let system_time = crate::head::batch_time(&self.head(), &self.buffers, at).await?;
        Ok(rtdb_index::head::Cut { basis: Basis::new(self.database_id(), at), system_time })
    }
}

impl MultiDatabase {
    /// The pin `name` while it is live by this database's folded witness ([`rtdb_index::fold_meta::FoldMeta::live_pins`]).
    fn live_pin(&self, meta: &rtdb_index::fold_meta::FoldMeta, name: &str) -> Option<HeldPin> {
        meta.live_pins(None).find_map(|(held, pin)| (held == name).then_some(pin))
    }
}

fn pin_unknown() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb/pin-unknown", "No pin of that name holds")
}

/// The bytes an export is handed out as, in CBOR.
#[derive(serde::Serialize, serde::Deserialize)]
struct Ticket {
    source: [u8; 16],
    pin: String,
    head: u64,
    cap: Option<i64>,
    definitions: Vec<(TableRef, BranchTable)>,
    files: Vec<([u8; 32], u64, [u8; 32])>,
    keyrings: Vec<KeyringId>,
    erased_through: Option<u64>,
}

impl ExportManifest {
    /// The ticket that hands this export out.
    pub fn ticket(&self) -> Result<Vec<u8>> {
        let ticket = Ticket {
            source: *self.source.as_bytes(), pin: self.pin.clone(), head: self.head, cap: self.cap.map(|cap| cap.0),
            definitions: self.definitions.clone(),
            files: self.files.iter().map(|file| (file.name.database_id.0, file.name.seq, file.digest)).collect(),
            keyrings: self.keyrings.clone(), erased_through: self.erased_through,
        };
        let mut bytes = Vec::new();
        ciborium::into_writer(&ticket, &mut bytes).map_err(|error| Anomaly::fault("rtdb/export-ticket", error.to_string()))?;
        Ok(bytes)
    }

    /// The export a ticket hands out; refuses `rtdb/export-ticket` for bytes no export wrote.
    pub fn from_ticket(ticket: &[u8]) -> Result<Self> {
        let ticket: Ticket = ciborium::from_reader(ticket)
            .map_err(|_| Anomaly::incorrect("rtdb/export-ticket", "The bytes are not an export ticket"))?;
        Ok(Self {
            source: Uuid::from_bytes(ticket.source), pin: ticket.pin, head: ticket.head, cap: ticket.cap.map(Timestamp),
            definitions: ticket.definitions,
            files: ticket.files.into_iter()
                .map(|(database_id, seq, digest)| ObjectRef { name: ObjectName { database_id: DatabaseId(database_id), seq }, digest })
                .collect(),
            keyrings: ticket.keyrings,
            erased_through: ticket.erased_through,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_export_ticket_round_trips_and_nothing_else_decodes_as_one() {
        let object = ObjectRef { name: ObjectName { database_id: DatabaseId([1; 32]), seq: 7 }, digest: [2; 32] };
        let manifest = ExportManifest {
            source: Uuid::from_bytes([3; 16]), pin: "nightly".into(), head: 9, cap: Some(Timestamp(150)), definitions: vec![],
            files: vec![object],
            keyrings: vec![KeyringId { lineage: rtdb_types::kernel::LineageId([4; 16]), keyring: [5; 16] }], erased_through: Some(4),
        };
        assert_eq!(ExportManifest::from_ticket(&manifest.ticket().unwrap()).unwrap(), manifest);
        assert_eq!(ExportManifest::from_ticket(b"ticket").unwrap_err().code, "rtdb/export-ticket");
    }
}
