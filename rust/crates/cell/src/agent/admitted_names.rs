//! What each name opened at the writers that this node holds.
//!
//! The admission of a name reads its binding and the birth record of its database in the cell's registers. While this node
//! holds the writer of the database, both stand: the birth record never changes its access or its feed key, and a name leaves
//! a database only after the seal that ended the writer, by a drop, a move or a declared loss. So a later write to the name
//! reads neither again, and a write that raced the seal is refused by the log, as it is after a read of the registers.
use std::{collections::HashMap, sync::Weak};

use parking_lot::Mutex;
use rtdb_history::attachment::access::AttachmentAccess;
use rtdb_storage_encoding::coord::DatabaseId;

use crate::seat::Seat;

#[derive(Clone)]
pub(super) struct AdmittedName {
    pub db_id: DatabaseId,
    pub access: AttachmentAccess,
    /// The birth feed key that a capability must cover. A configured account is admitted without it.
    pub birth_key: Option<Vec<u8>>,
    /// The seat that was held when the name was admitted.
    pub seat: Weak<Seat>,
}

/// A capability can address by the id of a database and a configured account cannot, so each has its own entries.
#[derive(Default)]
pub(super) struct AdmittedNames(Mutex<[HashMap<String, AdmittedName>; 2]>);

impl AdmittedNames {
    pub fn get(&self, name: &str, by_capability: bool) -> Option<AdmittedName> {
        self.0.lock()[usize::from(by_capability)].get(name).cloned()
    }

    /// Keeps `admitted`, and forgets each name whose seat is gone, so the names never outnumber the seats by more than the
    /// two that each can have.
    pub fn keep(&self, name: &str, admitted: AdmittedName) {
        let mut names = self.0.lock();
        let names = &mut names[usize::from(admitted.birth_key.is_some())];
        names.retain(|_, known| known.seat.strong_count() > 0);
        names.insert(name.to_owned(), admitted);
    }
}
