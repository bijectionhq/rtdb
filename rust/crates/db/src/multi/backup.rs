//! Pins, exports and backups at a time in the history window.
//!
//! A pin is a fork pin on a child that never exists: its id is derived from the pin's name and time, so the parent
//! holds the root a fork at that time would read, with every file it names, until the pin is released.
//! An export names that root's sealed files and keys rather than copying them, so destroying a key generation erases
//! what an export holds as it erases the database.
//! A backup is a pin and an export of it, taken on whatever cadence the control plane schedules.

use rtdb_format::journal::Record;
use rtdb_index::{
    catalog::{BoundedCatalog, root_name},
    fold_meta::BranchTable,
};
use rtdb_lineage::{Digest, Inc};
use rtdb_types::{
    Anomaly, Result, TableRef, Timestamp,
    rtdb_v1::Basis,
    kernel::{KeyName, ObjectRef, Pos},
};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::MultiDatabase;

/// A named hold on the database as of a system time: the root announced at `at`, whose top-page digest is `root`,
/// which a fork at `time` reads, kept until the pin is released.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TimePin {
    pub name: String,
    pub time: Timestamp,
    pub at: u64,
    pub root: Digest,
}

/// What an export of a pin holds: the pinned root, read as of `cap` when that is below the root's head, the table
/// definitions current at the time it is read as of, the sealed files the root's catalog names, and the key generations
/// they are sealed under.
/// A reader opens `root` and the files with the domain's keys, and reads each file under `cap` as a fork child would.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExportManifest {
    pub source: Uuid,
    pub root: ObjectRef,
    pub cap: Option<Timestamp>,
    pub definitions: Vec<(TableRef, BranchTable)>,
    pub files: Vec<ObjectRef>,
    pub keys: Vec<KeyName>,
}

/// The id a pin is held under, as a fork child of the database: distinct for each name and time, and disjoint in
/// practice from the incarnation ids real children are given.
pub fn pin_id(name: &str, time: Timestamp) -> Uuid {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.db.time-pin.v1");
    hash.update((name.len() as u64).to_be_bytes());
    hash.update(name.as_bytes());
    hash.update(time.0.to_be_bytes());
    let digest: [u8; 32] = hash.finalize().into();
    Uuid::from_bytes(digest[..16].try_into().expect("sixteen bytes"))
}

impl MultiDatabase {
    /// Pins the database as of `time` under `name`: the newest root, flushed through the head, held as a fork at
    /// `time` would hold it. A repeat with the same name and time returns the first pin's root.
    /// Refuses `basis-retired` below [`MultiDatabase::restorable_range`].
    pub async fn pin_time(&mut self, name: &str, time: Timestamp) -> Result<TimePin> {
        let id = pin_id(name, time);
        let (at, root) = match self.state().transactions.head().meta.fork_pin(id.as_bytes()) {
            Some(pin) => (pin.at, pin.root),
            None => {
                let point = self.fork_point(time).await?;
                self.fork(Inc(id), point.at).await?
            }
        };
        Ok(TimePin { name: name.to_owned(), time, at, root })
    }

    /// The system time of this database's batch at `basis`, which a pin at that basis is held at; refuses
    /// `basis-retired` for a basis of another incarnation or past the head.
    pub async fn basis_time(&self, basis: Basis) -> Result<Timestamp> {
        let head = self.state().transactions.head().clone();
        if basis.incarnation() != self.incarnation() || basis.position() > head.cut().basis.position() {
            return Err(super::fork::basis_retired());
        }
        crate::head::batch_time(&head, &self.options.buffers, basis.position()).await
    }

    /// Releases the pin `name` holds at `time`; releasing a pin that is not held changes nothing.
    pub async fn release_pin(&mut self, name: &str, time: Timestamp) -> Result<()> {
        let id = pin_id(name, time);
        if self.state().transactions.head().meta.fork_pin(id.as_bytes()).is_none() {
            return Ok(());
        }
        Box::pin(async move {
            self.refresh().await?;
            let tenure = self.authority()?;
            self.append_control(tenure, Record::ForkReleased { child: id }).await?;
            self.register_roots(tenure, None).await
        }).await
    }

    /// The manifest of the pin `name` holds at `time`; refuses `rtdb/pin-unknown` when no such pin is held.
    pub async fn export_pin(&self, name: &str, time: Timestamp) -> Result<ExportManifest> {
        let id = pin_id(name, time);
        let pin = self.state().transactions.head().meta.fork_pin(id.as_bytes())
            .ok_or_else(|| Anomaly::incorrect("rtdb/pin-unknown", "No pin of that name is held at that time"))?;
        let root = ObjectRef { name: root_name(crate::head::incarnation(self.options.database), Pos(pin.at)), digest: pin.root };
        let catalog = BoundedCatalog::install(root, &self.catalogs.store, std::sync::Arc::clone(&self.catalogs.cache)).await?;
        let meta = catalog.fold_meta()?.ok_or_else(|| Anomaly::fault("rtdb/pin-root", "The pinned root records no fold metadata"))?;
        let through = meta.head().system_time;
        let cap = (time < through).then_some(time);
        let definitions = meta.tables_at(cap.unwrap_or(through)).map(|(table, definition)| (table.clone(), definition.clone())).collect();
        let mut files = Vec::new();
        for table in catalog.tables().cloned().collect::<Vec<_>>() {
            files.extend(catalog.tries(&table).await?.files().iter().map(|file| file.object));
        }
        let keys = catalog.fold().sealed_keys().chain(catalog.fold().page_keys())
            .collect::<std::collections::BTreeSet<_>>().into_iter().collect();
        Ok(ExportManifest { source: self.options.database, root, cap, definitions, files, keys })
    }
}

/// The bytes an export is handed out as: the pin it reads, by name and time, and its manifest, in CBOR.
#[derive(serde::Serialize, serde::Deserialize)]
struct Ticket {
    name: String,
    time: i64,
    source: [u8; 16],
    root: ([u8; 32], u64, [u8; 32]),
    cap: Option<i64>,
    definitions: Vec<(TableRef, BranchTable)>,
    files: Vec<([u8; 32], u64, [u8; 32])>,
    keys: Vec<([u8; 32], u64)>,
}

fn object(object: &ObjectRef) -> ([u8; 32], u64, [u8; 32]) { (object.name.incarnation.0, object.name.seq, object.digest) }

impl ExportManifest {
    /// The ticket that hands this export out under the pin `name` holds at `time`.
    pub fn ticket(&self, name: &str, time: Timestamp) -> Result<Vec<u8>> {
        let ticket = Ticket {
            name: name.to_owned(), time: time.0, source: *self.source.as_bytes(), root: object(&self.root),
            cap: self.cap.map(|cap| cap.0), definitions: self.definitions.clone(), files: self.files.iter().map(object).collect(),
            keys: self.keys.iter().map(|key| (key.domain.0, key.generation)).collect(),
        };
        let mut bytes = Vec::new();
        ciborium::into_writer(&ticket, &mut bytes).map_err(|error| Anomaly::fault("rtdb/export-ticket", error.to_string()))?;
        Ok(bytes)
    }
}

/// The pin, by name and time, that an export ticket reads; refuses `rtdb/export-ticket` for bytes no export wrote.
pub fn ticket_pin(ticket: &[u8]) -> Result<(String, Timestamp)> {
    let ticket: Ticket = ciborium::from_reader(ticket)
        .map_err(|_| Anomaly::incorrect("rtdb/export-ticket", "The bytes are not an export ticket"))?;
    Ok((ticket.name, Timestamp(ticket.time)))
}

#[cfg(test)]
mod tests {
    use rtdb_types::kernel::{Incarnation, ObjectName};

    use super::*;

    #[test]
    fn an_export_ticket_names_the_pin_it_reads_and_nothing_else_decodes_as_one() {
        let object = ObjectRef { name: ObjectName { incarnation: Incarnation([1; 32]), seq: 7 }, digest: [2; 32] };
        let manifest = ExportManifest {
            source: Uuid::from_bytes([3; 16]), root: object, cap: Some(Timestamp(150)), definitions: vec![],
            files: vec![object], keys: vec![KeyName { domain: Incarnation([4; 32]), generation: 1 }],
        };
        let ticket = manifest.ticket("nightly", Timestamp(150)).unwrap();
        assert_eq!(ticket_pin(&ticket).unwrap(), ("nightly".to_owned(), Timestamp(150)));
        assert_eq!(ticket_pin(b"ticket").unwrap_err().code, "rtdb/export-ticket");
        assert_ne!(pin_id("nightly", Timestamp(150)), pin_id("nightly", Timestamp(151)), "a pin is named by its time too");
    }
}
