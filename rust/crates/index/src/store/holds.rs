use rtdb_crypt::store_watch_drain::Proof as WatchDrainProof;
use rtdb_format::db_log::{OrderedStoreHold, StoreHoldChange};
use rtdb_index_meta::{FoldMeta, FoldMetaEffect, StoreHeld};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp, rtdb_v1::Basis};

const MAX_DATABASE_HOLDS: usize = 256;
const MAX_READER_HOLDS: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreVersionHoldKey {
    pub basis: Basis,
    pub id: [u8; 16],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreVersionHold {
    pub key: StoreVersionHoldKey,
    pub expires_at: Timestamp,
    pub change_history: bool,
}

#[derive(Clone, Copy, Debug)]
pub enum StoreVersionHoldRequest {
    Retain { basis: Basis, expires_at: Timestamp, change_history: bool },
    Reopen(StoreVersionHoldKey),
    Release(StoreVersionHoldKey),
    DrainWatch { key: StoreVersionHoldKey, proof: WatchDrainProof },
}

impl StoreVersionHoldRequest {
    pub fn basis(self) -> Basis {
        match self {
            Self::Retain { basis, .. } => basis,
            Self::Reopen(key) | Self::Release(key) | Self::DrainWatch { key, .. } => key.basis,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreVersionHoldReply {
    Held(StoreVersionHold),
    Released(StoreVersionHoldKey),
    WatchDrained { key: StoreVersionHoldKey, receiver: [u8; 16] },
}

/// Passive: a view of the Store holds folded into the head's fold metadata, which a root carries, so that a database
/// opened from a root holds every hold admitted before it.
pub struct StoreHolds<'a>(&'a FoldMeta);

fn retains(hold: &OrderedStoreHold, lower: i64) -> bool {
    hold.watch_turn.is_some() || lower < hold.expires_at_micros
}

fn valid_read_admission(hold: &OrderedStoreHold) -> bool {
    hold.watch_turn.is_none_or(|turn| turn.receipt != [0; 16]
        && turn.receipt != hold.id && turn.receiver.session != [0; 16] && turn.receiver.drain_key != [0; 32])
}

impl<'a> StoreHolds<'a> {
    pub fn of(meta: &'a FoldMeta) -> Self { Self(meta) }

    pub fn holds(&self) -> impl Iterator<Item = &'a OrderedStoreHold> + 'a {
        self.0.store().holds().map(|held| &held.hold)
    }

    fn held(&self, id: &[u8; 16]) -> Option<&'a OrderedStoreHold> {
        self.0.store().hold(id).map(|held| &held.hold)
    }

    pub fn check_floor(&self, keep_from: u64, lower: i64) -> Result<()> {
        if self.holds().any(|hold| retains(hold, lower) && hold.basis.position() < keep_from) {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/purge-retention",
                "An admitted Store reader still retains history"));
        }
        Ok(())
    }

    fn count_for(&self, reader: [u8; 32], lower: i64) -> usize {
        self.holds().filter(|hold| hold.reader == reader && retains(hold, lower)).count()
    }

    pub fn check_new(&self, hold: OrderedStoreHold, lower: i64) -> Result<()> {
        if hold.id == [0; 16] || hold.reader == [0; 32] || self.held(&hold.id).is_some() || hold.expires_at_micros <= lower
            || !valid_read_admission(&hold)
        {
            return Err(invalid_hold("A Store hold must be new, live and bound to its reader"));
        }
        if let Some(turn) = hold.watch_turn {
            let key = StoreVersionHoldKey { basis: hold.basis, id: turn.receipt };
            let receipt = self.find(key, hold.reader, lower)?;
            if (hold.change_history && !receipt.change_history) || receipt.expires_at_micros != hold.expires_at_micros {
                return Err(invalid_hold("A Store read turn must match its exact live receipt"));
            }
        }
        if self.holds().filter(|hold| retains(hold, lower)).count() >= MAX_DATABASE_HOLDS
            || self.count_for(hold.reader, lower) >= MAX_READER_HOLDS
        {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.store/hold-quota",
                "The Store retention quota is full"));
        }
        Ok(())
    }

    /// The fold-metadata effect of `change`, checked against the folded holds; `floor` is the history floor where it
    /// applies.
    pub fn effect(&self, change: StoreHoldChange, lower: i64, floor: Timestamp) -> Result<FoldMetaEffect> {
        match change {
            StoreHoldChange::Retain(hold) => {
                self.check_new(hold, lower)?;
                Ok(FoldMetaEffect::RetainStoreHold { held: StoreHeld { hold, floor }, lower })
            },
            StoreHoldChange::Release(hold) => self.release(hold, lower),
            StoreHoldChange::DrainedWatch { turn, signature } => {
                let watch = turn.watch_turn.ok_or_else(|| invalid_hold("A Store watch drain needs an ordered turn"))?;
                let proof = WatchDrainProof { receiver: watch.receiver.session, signature };
                proof.verify(&watch.receiver.drain_key)?;
                self.release(turn, lower)
            },
        }
    }

    fn release(&self, hold: OrderedStoreHold, lower: i64) -> Result<FoldMetaEffect> {
        if self.held(&hold.id) != Some(&hold) || !retains(&hold, lower) {
            return Err(invalid_hold("A Store hold release must name its exact ordered admission"));
        }
        Ok(FoldMetaEffect::ReleaseStoreHold { id: hold.id, lower })
    }

    pub fn in_flight(&self, key: StoreVersionHoldKey) -> Option<OrderedStoreHold> {
        self.held(&key.id).filter(|hold| hold.watch_turn.is_some() && hold.basis == key.basis).copied()
    }

    pub fn find(&self, key: StoreVersionHoldKey, reader: [u8; 32], now: i64) -> Result<OrderedStoreHold> {
        self.held(&key.id)
            .filter(|hold| hold.watch_turn.is_none() && hold.reader == reader && hold.basis == key.basis && now < hold.expires_at_micros)
            .copied().ok_or_else(hold_unavailable)
    }
}

fn invalid_hold(message: &str) -> Anomaly {
    Anomaly::fault("rtdb.store/hold-record", message)
}

pub fn hold_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb.store/hold-unavailable",
        "The Store Version hold is unavailable")
}
