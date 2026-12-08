//! Damage that side-index readers report, and the repair mailbox the database's derived builds drain
//! (Pass K §2, §3 Q1, K-18, K-20).
//!
//! A reader that cannot read a covering record's object declines the partition `Damaged` and names the artefact.
//! The host decline policy posts a [`RepairRequest`] here. The derived lane plans a rebuild for every covered owner
//! whose covering record names a pending artefact, ahead of its ordinary jobs, and settles the request once the
//! rebuild is planned. A rebuild that fails leaves the artefact damaged, so the next read posts it again.

use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicU64, Ordering},
};

use event_listener::Event;
use parking_lot::Mutex;
use rtdb_blob::key::ObjectKey;
use rtdb_format::derived::KindId;
use rtdb_value::id::TableRef;

/// Why a reader found a derived object damaged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DamageCause {
    Missing,
    Corrupt,
}

impl DamageCause {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Corrupt => "corrupt",
        }
    }
}

/// What a reader reports when it declines a partition for damage: the artefact whose object it could not use.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Damage {
    pub artefact: ObjectKey,
    pub cause: DamageCause,
}

/// The repair the host decline policy posts for one damaged artefact: `(database, kind, artefact, cause)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairRequest {
    pub database: String,
    pub kind: KindId,
    pub table: TableRef,
    pub damage: Damage,
}

/// Monitor Object: the artefacts readers found damaged and no rebuild has been planned for yet.
///
/// It is keyed by artefact, the object of exactly one build. Two databases reach one artefact only by holding the
/// record their fork inherited, and then the object is damaged for both, so each database's lane rebuilds its own.
#[derive(Default)]
pub struct DerivedRepairs {
    pending: Mutex<BTreeMap<ObjectKey, RepairRequest>>,
    generation: AtomicU64,
    posted: Event,
}

impl DerivedRepairs {
    /// Records `request` and wakes every lane waiting in [`Self::posted_after`].
    pub fn post(&self, request: RepairRequest) {
        self.pending.lock().insert(request.damage.artefact.clone(), request);
        self.generation.fetch_add(1, Ordering::AcqRel);
        self.posted.notify(usize::MAX);
    }

    pub fn is_pending(&self, artefact: &ObjectKey) -> bool {
        self.pending.lock().contains_key(artefact)
    }

    /// Takes the request for `artefact` once a rebuild of it is planned.
    pub fn settle(&self, artefact: &ObjectKey) -> Option<RepairRequest> {
        self.pending.lock().remove(artefact)
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Returns the generation once a request is posted after `seen`; returns at once if one already was.
    pub async fn posted_after(&self, seen: u64) -> u64 {
        loop {
            let listener = self.posted.listen();
            let generation = self.generation();
            if generation != seen {
                return generation;
            }
            listener.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(artefact: &str, cause: DamageCause) -> RepairRequest {
        RepairRequest {
            database: "xtdb".into(),
            kind: KindId::literal("search"),
            table: TableRef::new("public", "docs"),
            damage: Damage { artefact: ObjectKey::new(artefact).unwrap(), cause },
        }
    }

    #[tokio::test]
    async fn a_posted_repair_is_pending_until_settled_and_wakes_a_waiting_lane() {
        let repairs = std::sync::Arc::new(DerivedRepairs::default());
        let seen = repairs.generation();
        let waiter = tokio::spawn({
            let repairs = std::sync::Arc::clone(&repairs);
            async move { repairs.posted_after(seen).await }
        });
        repairs.post(request("tables/docs/artefacts/a", DamageCause::Corrupt));
        assert_eq!(waiter.await.unwrap(), seen + 1);

        let artefact = ObjectKey::new("tables/docs/artefacts/a").unwrap();
        assert!(repairs.is_pending(&artefact));
        assert!(!repairs.is_pending(&ObjectKey::new("tables/docs/artefacts/b").unwrap()));
        assert_eq!(repairs.settle(&artefact).unwrap().damage.cause, DamageCause::Corrupt);
        assert!(!repairs.is_pending(&artefact));
        assert_eq!(repairs.posted_after(seen).await, seen + 1);
    }
}
