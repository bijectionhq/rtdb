//! The tagged directory publishes the entire edit, including the new contents
//! of changed slots. Readers can use those contents immediately. Before the
//! next edit, any writer can finish installing them and clear the redo data.
//! A losing proposal never writes a slot. Empty slots are reused, and a
//! revision in every slot prevents an old helper from overwriting its reuse.

use std::{collections::BTreeSet, ops::Bound::{Excluded, Unbounded}};

use super::*;

const PAGE: &[u8] = rtdb_value::format_tag::named(b"rtdb/installed-keepers-page/v1\0");
const CAPACITY: usize = 32;

fn page_key(db: &DbRef, slot: u64) -> String {
    logkeeper::locator::head_annex_key(db, &format!("installed-keepers-{slot:016x}"))
}

#[derive(Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Directory {
    revision: u64,
    /// Last segment in each nonempty slot, in segment order.
    pages: BTreeMap<Uuid, Location>,
    pending: BTreeMap<u64, Replacement>,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Location {
    slot: u64,
    revision: u64,
    pools: BTreeMap<String, usize>,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Replacement {
    /// None only for a newly allocated slot, which must be vacant.
    prior: Option<String>,
    page: InstalledKeepers,
}

impl InstalledKeepers {
    fn pools(&self, db: &DbRef) -> Result<BTreeMap<String, usize>, RegisterError> {
        let mut pools = BTreeMap::new();
        for (id, entry) in &self.segments {
            let pool = match &entry.segment {
                InstalledSegment::Roster(roster) => roster.pool.clone(),
                InstalledSegment::Empty(bytes) => {
                    let genesis = InstalledSegment::open(bytes, db, SegmentId(id.as_u128())).map_err(|_| malformed())?;
                    genesis.db.pool.name.as_str().to_owned()
                }
            };
            *pools.entry(pool).or_default() += 1;
        }
        Ok(pools)
    }
}

impl Directory {
    /// The departure fence relies on these counts without opening every slot.
    /// No slot may represent two disjoint ranges or an empty range.
    fn validate(&self, db: &DbRef) -> Result<(), RegisterError> {
        let mut occupied = BTreeSet::new();
        let mut previous: Option<Uuid> = None;
        for (&last, location) in &self.pages {
            if location.revision == 0 || location.revision > self.revision || !occupied.insert(location.slot)
                || location.pools.is_empty() || location.pools.len() > CAPACITY
                || location.pools.iter().any(|(name, count)| {
                    *count == 0 || *count > CAPACITY || PoolName::new(name.clone()).is_none()
                })
            {
                return Err(malformed());
            }
            // Each term and the number of terms were bounded above.
            let count = location.pools.values().sum::<usize>();
            let room = previous.map_or_else(|| last.as_u128().saturating_add(1), |id| last.as_u128() - id.as_u128());
            if count > CAPACITY || count as u128 > room { return Err(malformed()); }
            if let Some(edit) = self.pending.get(&location.slot) {
                if edit.page.revision != location.revision || edit.page.segments.len() != count
                    || edit.page.segments.first_key_value().is_some_and(|(first, _)| previous.is_some_and(|id| id >= *first))
                    || edit.page.segments.last_key_value().map(|(id, _)| *id) != Some(last)
                    || edit.page.pools(db)? != location.pools
                {
                    return Err(malformed());
                }
            }
            previous = Some(last);
        }
        for (&slot, edit) in &self.pending {
            if edit.page.revision == 0 || edit.page.revision != self.revision
                || edit.page.segments.is_empty() == occupied.contains(&slot)
            {
                return Err(malformed());
            }
        }
        Ok(())
    }

    pub(super) fn advance(&mut self) -> Result<(), RegisterError> {
        self.revision = self.revision.checked_add(1).ok_or_else(malformed)?;
        Ok(())
    }

    pub(super) fn clear(&self, db: &DbRef) -> bool {
        !self.pages.values().any(|location| location.pools.contains_key(db.pool.name.as_str()))
    }

    fn vacant(&self) -> Result<u64, RegisterError> {
        let occupied: BTreeSet<_> = self.pages.values().map(|location| location.slot)
            .chain(self.pending.keys().copied()).collect();
        (0..=u64::MAX).find(|slot| !occupied.contains(slot)).ok_or_else(malformed)
    }

    fn replace(&mut self, db: &DbRef, slot: u64, prior: Option<Tag>, mut page: InstalledKeepers) -> Result<(), RegisterError> {
        page.revision = self.revision;
        if let Some((&last, _)) = page.segments.last_key_value() {
            let location = Location { slot, revision: self.revision, pools: page.pools(db)? };
            if self.pages.insert(last, location).is_some() { return Err(malformed()); }
        }
        if self.pending.insert(slot, Replacement { prior: prior.map(|tag| tag.0), page }).is_some() {
            return Err(malformed());
        }
        Ok(())
    }

    /// Check every page against the same directory image. A slot ahead of
    /// that image means the reader raced an edit and must begin again.
    async fn read_page(
        &mut self, registers: &ScopedHeadRegisters, db: &DbRef, last: Uuid,
    ) -> Result<(InstalledKeepers, Option<Tag>), RegisterError> {
        let location = self.pages.get(&last).ok_or_else(malformed)?;
        let (page, tag) = if let Some(edit) = self.pending.remove(&location.slot) {
            (edit.page, None)
        } else {
            let key = page_key(db, location.slot);
            let (bytes, tag) = registers.store.get(&key).await?.ok_or_else(|| RegisterError::unprovisioned(&key))?;
            (read_tagged_json::<InstalledKeepers>(PAGE, &bytes)?, Some(tag))
        };
        if page.revision > location.revision { return Err(RegisterError::Busy); }
        let first = page.segments.first_key_value().ok_or_else(malformed)?.0;
        if page.revision != location.revision || page.segments.len() > CAPACITY
            || page.segments.last_key_value().map(|(id, _)| *id) != Some(last)
            || self.pages.range(..last).next_back().is_some_and(|(previous, _)| previous >= first)
            || page.pools(db)? != location.pools
        {
            return Err(malformed());
        }
        Ok((page, tag))
    }

    /// The caller has opened a clean directory and advanced its revision.
    /// Registration can add one entry. Handover can only remove entries.
    pub(super) async fn change_page(
        &mut self, registers: &ScopedHeadRegisters, db: &DbRef, id: Uuid,
        change: impl FnOnce(&mut InstalledKeepers) -> Result<bool, RegisterError>,
    ) -> Result<(), RegisterError> {
        let last = self.pages.range(id..).next().or_else(|| self.pages.last_key_value()).map(|(&last, _)| last);
        let (mut page, prior) = match last {
            Some(last) => self.read_page(registers, db, last).await?,
            None => (InstalledKeepers::default(), None),
        };
        if !change(&mut page)? { return Ok(()); }
        let slot = match last {
            Some(last) => self.pages.remove(&last).ok_or_else(malformed)?.slot,
            None => self.vacant()?,
        };
        if page.segments.len() > CAPACITY {
            let middle = *page.segments.keys().nth(CAPACITY / 2).ok_or_else(malformed)?;
            let right = InstalledKeepers { revision: self.revision, segments: page.segments.split_off(&middle) };
            self.replace(db, slot, prior, page)?;
            self.replace(db, self.vacant()?, None, right)
        } else {
            self.replace(db, slot, prior, page)
        }
    }

    pub(super) async fn forget(
        &mut self, registers: &ScopedHeadRegisters, db: &DbRef, receipts: &[KeeperJournaled<SegmentKeepers>],
    ) -> Result<(), RegisterError> {
        let mut groups = BTreeMap::<Uuid, Vec<_>>::new();
        for receipt in receipts {
            if !receipt.roster().db.same_database(db) { return Err(malformed()); }
            let id = Uuid::from_u128(receipt.roster().segment.0);
            if let Some((&last, _)) = self.pages.range(id..).next() {
                groups.entry(last).or_default().push(receipt);
            }
        }
        for (last, group) in groups {
            self.change_page(registers, db, last, |page| page.forget(db, &group)).await?;
        }
        Ok(())
    }

    pub(super) fn changed(&self) -> bool { !self.pending.is_empty() }

    async fn entries(
        mut self, registers: &ScopedHeadRegisters, db: &DbRef, after: Option<DepartureCursor>, limit: usize, only: Option<Uuid>,
    ) -> Result<(Vec<(Uuid, Installation)>, Option<DepartureCursor>), RegisterError> {
        if let Some(id) = only {
            let Some((&last, _)) = self.pages.range(id..).next() else { return Ok((Vec::new(), None)) };
            let (mut page, _) = self.read_page(registers, db, last).await?;
            return Ok((page.segments.remove_entry(&id).into_iter().collect(), None));
        }
        let remaining = match after {
            Some(cursor) => cursor.remaining,
            None => self.pages.values().flat_map(|location| location.pools.values())
                .try_fold(0usize, |total, count| total.checked_add(*count)).ok_or_else(malformed)?,
        };
        let mut batch = Vec::new();
        let mut lower = after.map_or(Unbounded, |cursor| Excluded(cursor.after));
        while let Some((&last, _)) = self.pages.range((lower, Unbounded)).next() {
            let (page, _) = self.read_page(registers, db, last).await?;
            for (id, entry) in page.segments {
                if after.is_some_and(|cursor| id <= cursor.after) { continue; }
                batch.push((id, entry));
                if batch.len() == remaining { return Ok((batch, None)); }
                if batch.len() == limit {
                    let more = self.pages.last_key_value().is_some_and(|(end, _)| *end > id);
                    let next = more.then_some(DepartureCursor { after: id, remaining: remaining - batch.len() });
                    return Ok((batch, next));
                }
            }
            lower = Excluded(last);
        }
        Ok((batch, None))
    }
}

impl ScopedHeadRegisters {
    pub(in super::super) async fn provision_installed_keepers(&self, db: &DbRef) -> Result<(), RegisterError> {
        let empty = tagged_json(INSTALLED, &Directory::default())?;
        self.provision_if_absent(&installed_keepers_key(db), empty).await
    }

    async fn directory(&self, db: &DbRef) -> Result<(Directory, Tag), RegisterError> {
        let key = installed_keepers_key(db);
        let (bytes, tag) = self.store.get(&key).await?.ok_or_else(|| RegisterError::unprovisioned(&key))?;
        let directory: Directory = read_tagged_json(INSTALLED, &bytes)?;
        directory.validate(db)?;
        Ok((directory, tag))
    }

    pub(super) async fn installation_entries(
        &self, db: &DbRef, after: Option<DepartureCursor>, limit: usize, only: Option<Uuid>,
    ) -> ReadResult<(Vec<(Uuid, Installation)>, Option<DepartureCursor>)> {
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let decode = |error| if error == malformed() { Refusal::Corrupted } else { read_error(error) };
            let (directory, _) = self.directory(db).await.map_err(decode)?;
            match directory.entries(self, db, after, limit, only).await {
                Err(RegisterError::Busy) => continue,
                other => return other.map_err(decode),
            }
        }
        Err(Refusal::Busy)
    }

    async fn install_page(&self, db: &DbRef, slot: u64, edit: &Replacement) -> Result<bool, RegisterError> {
        let key = page_key(db, slot);
        let bytes = tagged_json(PAGE, &edit.page)?;
        let tag = if let Some(tag) = &edit.prior {
            Tag(tag.clone())
        } else {
            // Missing objects may read Denied. Try creation first even for
            // a recycled slot. Only an older, emptied page can be reused.
            let Some(held) = create_idempotent(self.store.as_ref(), &key, bytes.clone()).await? else { return Ok(true) };
            let existing: InstalledKeepers = read_tagged_json(PAGE, &held.bytes)?;
            if existing.revision >= edit.page.revision || !existing.segments.is_empty() { return Ok(false); }
            held.tag
        };
        match put_if_exact(self.store.as_ref(), &key, bytes.clone(), Condition::Matches(tag)).await {
            Ok(_) => Ok(true),
            Err(RegisterError::Lost) => Ok(self.store.get(&key).await?.is_some_and(|(held, _)| held == bytes)),
            Err(error) => Err(error),
        }
    }

    async fn write_directory(&self, db: &DbRef, directory: &Directory, tag: Tag) -> Result<Option<Tag>, RegisterError> {
        let bytes = tagged_json(INSTALLED, directory)?;
        let put = put_if_exact(self.store.as_ref(), &installed_keepers_key(db), bytes, Condition::Matches(tag)).await;
        match draft_step::swapped(super::super::annex_records::told(&put), true) {
            draft_step::After::Written => put.map(Some),
            draft_step::After::Again => Ok(None),
            draft_step::After::Failed => put.map(Some),
        }
    }

    async fn finish_pages(&self, db: &DbRef, mut directory: Directory, tag: Tag) -> Result<Option<(Directory, Tag)>, RegisterError> {
        for (slot, edit) in std::mem::take(&mut directory.pending) {
            if !self.install_page(db, slot, &edit).await? { return Ok(None); }
        }
        Ok(self.write_directory(db, &directory, tag).await?.map(|tag| (directory, tag)))
    }

    pub(super) async fn edit_directory(&self, db: &DbRef) -> Result<(Directory, Tag), RegisterError> {
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (directory, tag) = self.directory(db).await?;
            if !directory.changed() { return Ok((directory, tag)); }
            if let Some(clean) = self.finish_pages(db, directory, tag).await? { return Ok(clean); }
        }
        Err(RegisterError::Busy)
    }

    pub(super) async fn save_installed(&self, db: &DbRef, directory: Directory, tag: Tag) -> Result<bool, RegisterError> {
        let Some(published) = self.write_directory(db, &directory, tag).await? else { return Ok(false) };
        // The publication stands even if another writer completes its slots
        // and wins the comparison that clears the redo data.
        if directory.changed() { let _ = self.finish_pages(db, directory, published).await?; }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::{db, insert, segment};
    use rtdb_log_release::keeper_journaled;

    #[tokio::test]
    async fn the_fence_refuses_a_directory_that_cannot_account_for_its_slots() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = db();
        registers.provision_installed_keepers(&db).await.unwrap();
        for id in 1..=33 { insert(&registers, &db, id, "p1").await; }
        let (mut directory, tag) = registers.directory(&db).await.unwrap();
        let (&first, _) = directory.pages.first_key_value().unwrap();
        let (&last, _) = directory.pages.last_key_value().unwrap();
        let first_slot = directory.pages[&first].slot;
        let old_slot = directory.pages[&last].slot;
        directory.pages.get_mut(&last).unwrap().slot = first_slot;
        assert!(directory.validate(&db).is_err());
        directory.pages.get_mut(&last).unwrap().slot = old_slot;
        for value in [0, CAPACITY + 1, usize::MAX] {
            directory.pages.get_mut(&last).unwrap().pools.insert("p1".into(), value);
            assert!(directory.validate(&db).is_err());
        }
        for location in directory.pages.values_mut() { location.pools.clear(); }
        registers.write_directory(&db, &directory, tag).await.unwrap().unwrap();
        assert!(registers.installations_clear(&db).await.is_err());
        assert_eq!(registers.installed_keepers(&db).await, Err(Refusal::Corrupted));
    }

    #[tokio::test]
    async fn a_split_is_visible_before_both_slots_land_and_the_next_writer_finishes_it() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = db();
        registers.provision_installed_keepers(&db).await.unwrap();
        for id in 1..=32 { insert(&registers, &db, id, "p1").await; }
        let (mut draft, tag) = registers.edit_directory(&db).await.unwrap();
        draft.advance().unwrap();
        let id = Uuid::from_u128(33);
        draft.change_page(&registers, &db, id, |page| {
            Ok(page.segments.insert(id, segment("p2", 33)).is_none())
        }).await.unwrap();
        assert_eq!(draft.pending.len(), 2);
        let published = registers.write_directory(&db, &draft, tag).await.unwrap().unwrap();
        assert_eq!(registers.installed_keepers(&db).await.unwrap().len(), 33);
        let (&slot, first) = draft.pending.first_key_value().unwrap();
        assert!(registers.install_page(&db, slot, first).await.unwrap());
        let installed = registers.installed_keepers(&db).await.unwrap();
        assert_eq!(installed.len(), 33);
        let receipts: Vec<_> = installed.into_iter().map(keeper_journaled).collect();
        registers.hand_over_installed(&db, &receipts).await.unwrap();
        assert!(registers.installed_keepers(&db).await.unwrap().is_empty());
        insert(&registers, &db, 99, "p1").await;
        let (current, _) = registers.directory(&db).await.unwrap();
        assert!(current.pending.is_empty());
        assert_eq!(current.pages.values().next().unwrap().slot, slot);
        assert!(registers.finish_pages(&db, draft, published).await.unwrap().is_none());
        let retained = registers.installed_keepers(&db).await.unwrap();
        assert_eq!(retained.len(), 1);
        assert_eq!(retained[0].segment, SegmentId(99));
    }

    #[tokio::test]
    async fn a_stale_directory_cannot_read_the_replacement_occupant_of_its_slot() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = db();
        registers.provision_installed_keepers(&db).await.unwrap();
        insert(&registers, &db, 7, "p1").await;
        let (stale, _) = registers.directory(&db).await.unwrap();
        insert(&registers, &db, 8, "p2").await;
        assert!(matches!(stale.entries(&registers, &db, None, 1, None).await, Err(RegisterError::Busy)));
        assert_eq!(registers.installed_keepers(&db).await.unwrap().len(), 2);
    }
}
