//! The keepers of every segment a head installs, in one tagged object per database in the head's annex.
//!
//! A segment takes its first record only after a head swap installs it, and its members are here before that swap is sent.
//! So a segment that is not here never held a record. The chain of predecessors names the members too, but it breaks
//! where no keeper describes a segment, and everything older is then unknown. An entry goes only once the collection
//! ledger holds the row that asks those keepers to drop the segment. A swap that lost leaves an entry behind, whose
//! keepers are asked like any other and answer that they store nothing.

use std::collections::BTreeMap;

use logkeeper_contract::{KeeperId, Member, PoolName, SegmentGenesis, StoreIncarnation, Zone};

use super::*;
use crate::database_scope::SegmentKeepers;

fn installed_keepers_key(db: &DbRef) -> String {
    logkeeper::locator::head_annex_key(db, "installed-keepers")
}

#[derive(Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct InstalledKeepers {
    segments: BTreeMap<Uuid, InstalledSegment>,
}

/// A database moves between the pools of one cell and domain, which its head's address names, so an entry adds its pool.
#[derive(PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct InstalledSegment {
    pool: String,
    /// When its genesis was issued.
    issued_ms: u64,
    members: Vec<InstalledMember>,
}

#[derive(PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct InstalledMember {
    keeper: Uuid,
    zone: String,
    store: Uuid,
}

impl InstalledSegment {
    fn of(genesis: &SegmentGenesis) -> Self {
        Self {
            pool: genesis.db.pool.name.as_str().to_owned(), issued_ms: genesis.issued_ms(),
            members: genesis.members.iter().map(|member| InstalledMember {
                keeper: Uuid::from_u128(member.keeper.0), zone: member.zone.as_str().to_owned(),
                store: Uuid::from_u128(member.store.0),
            }).collect(),
        }
    }

    fn keepers(self, db: &DbRef, segment: Uuid) -> Option<SegmentKeepers> {
        let (mut db, issued_by_ms) = (db.clone(), self.issued_ms);
        db.pool.name = PoolName::new(self.pool)?;
        let members = self.members.into_iter().map(|member| Some(Member {
            keeper: KeeperId(member.keeper.as_u128()), zone: Zone::new(member.zone)?,
            store: StoreIncarnation(member.store.as_u128()),
        })).collect::<Option<Vec<_>>>()?;
        (!members.is_empty()).then_some(SegmentKeepers { db, segment: SegmentId(segment.as_u128()), members, issued_by_ms })
    }
}

impl InstalledKeepers {
    /// Whether the entry is new. The segment's id binds its genesis, so another set of members under it is corruption.
    fn record(&mut self, segment: Uuid, entry: InstalledSegment) -> Result<bool, RegisterError> {
        match self.segments.get(&segment) {
            Some(held) if *held == entry => Ok(false),
            Some(_) => Err(malformed()),
            None => {
                self.segments.insert(segment, entry);
                Ok(true)
            }
        }
    }

    fn forget(&mut self, segments: &[SegmentId]) -> bool {
        let before = self.segments.len();
        for segment in segments {
            self.segments.remove(&Uuid::from_u128(segment.0));
        }
        self.segments.len() != before
    }
}

impl ScopedHeadRegisters {
    /// The object is there from the database's birth, so a missing one is a fault and never an empty set.
    pub(super) async fn provision_installed_keepers(&self, db: &DbRef) -> Result<(), RegisterError> {
        let empty = serde_json::to_vec(&InstalledKeepers::default()).map_err(|_| malformed())?;
        self.provision_if_absent(&installed_keepers_key(db), empty.into()).await
    }

    async fn read_installed_keepers(&self, db: &DbRef) -> Result<(InstalledKeepers, Tag), RegisterError> {
        let key = installed_keepers_key(db);
        let (bytes, tag) = self.store.get(&key).await?.ok_or_else(|| RegisterError::unprovisioned(&key))?;
        Ok((serde_json::from_slice(&bytes).map_err(|_| malformed())?, tag))
    }

    async fn update_installed_keepers(
        &self, db: &DbRef, update: impl Fn(&mut InstalledKeepers) -> Result<bool, RegisterError>,
    ) -> Result<(), RegisterError> {
        let key = installed_keepers_key(db);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (mut installed, tag) = self.read_installed_keepers(db).await?;
            if !update(&mut installed)? { return Ok(()); }
            let bytes = serde_json::to_vec(&installed).map_err(|_| malformed())?;
            match put_if_exact(self.store.as_ref(), &key, bytes.into(), Condition::Matches(tag)).await {
                Ok(_) => return Ok(()),
                // An ambiguous write may have landed. The next read decides.
                Err(RegisterError::Lost | RegisterError::Ambiguous) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(RegisterError::Busy)
    }

    /// Records the members of the segment that `next` would install. The head swap that installs it may be sent only after
    /// this returns. A node's own served log is born, rolled and kept by that node alone and never ends, so it has none.
    pub(super) async fn record_installed_keepers(&self, next: &HeadRecord) -> Result<(), RegisterError> {
        let Head::Hot { genesis, .. } = &next.head else { return Ok(()); };
        if self.source.get().is_some_and(|bound| matches!(bound.cut_source(&next.db), CutSource::Served)) {
            return Ok(());
        }
        let segment = Uuid::from_u128(genesis.id().0);
        self.update_installed_keepers(&next.db, |installed| installed.record(segment, InstalledSegment::of(genesis))).await
    }

    /// Every segment that a head installed or tried to install, and that the collection ledger has not taken over.
    pub(crate) async fn installed_keepers(&self, db: &DbRef) -> ReadResult<Vec<SegmentKeepers>> {
        let (installed, _) = self.read_installed_keepers(db).await.map_err(read_error)?;
        installed.segments.into_iter()
            .map(|(segment, entry)| entry.keepers(db, segment).ok_or(Refusal::Corrupted)).collect()
    }

    /// Drops the entries of `segments`. The caller already stored what each one's keepers owe.
    pub(crate) async fn forget_installed_keepers(&self, db: &DbRef, segments: &[SegmentId]) -> ReadResult<()> {
        self.update_installed_keepers(db, |installed| Ok(installed.forget(segments))).await.map_err(read_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn segment(pool: &str, store: u128) -> InstalledSegment {
        InstalledSegment {
            pool: pool.into(), issued_ms: 5,
            members: vec![InstalledMember { keeper: Uuid::from_u128(1), zone: "z1".into(), store: Uuid::from_u128(store) }],
        }
    }

    fn db() -> DbRef {
        DbRef {
            cell: logkeeper_contract::CellId::new("cell").unwrap(),
            pool: logkeeper_testkit::pool_in(logkeeper_contract::DomainId::new("d1").unwrap(), "p1"),
            db: logkeeper_contract::DbId(1),
        }
    }

    #[tokio::test]
    async fn an_entry_names_its_own_pool_and_goes_only_by_name() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = db();
        assert!(registers.installed_keepers(&db).await.is_err(), "an object that is gone is not an empty set");
        registers.provision_installed_keepers(&db).await.unwrap();
        let mut moved = db.clone();
        moved.pool.name = PoolName::new("p2").unwrap();
        for (id, pool) in [(7, "p1"), (8, "p2")] {
            registers.update_installed_keepers(&db, |held| held.record(Uuid::from_u128(id), segment(pool, id))).await.unwrap();
        }
        let held = registers.installed_keepers(&moved).await.unwrap();
        assert_eq!(held.iter().map(|kept| (kept.segment.0, kept.db.pool.name.as_str(), kept.members[0].store.0)).collect::<Vec<_>>(),
            [(7, "p1", 7), (8, "p2", 8)]);
        registers.forget_installed_keepers(&db, &[SegmentId(7), SegmentId(99)]).await.unwrap();
        let left = registers.installed_keepers(&db).await.unwrap();
        assert_eq!(left.iter().map(|kept| kept.segment.0).collect::<Vec<_>>(), [8]);
    }

    #[test]
    fn one_segment_never_changes_its_members() {
        let mut held = InstalledKeepers::default();
        assert_eq!(held.record(Uuid::from_u128(7), segment("p1", 7)), Ok(true));
        assert_eq!(held.record(Uuid::from_u128(7), segment("p1", 7)), Ok(false));
        assert_eq!(held.record(Uuid::from_u128(7), segment("p1", 8)), Err(malformed()));
    }
}
