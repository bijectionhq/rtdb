//! Ends the search by unit of an erase whose issuer ended before a root at or past the erase was searched.
//!
//! The settled disposal of the issuer ends it too, but that waits for each living fork, and the receipt would wait with it. Once
//! no root of the issuer is left, only its relatives can read its files. A fork that resolved the erase searches them with its
//! own entry. A database that was born or continued behind the erase owes no such entry, so its files are searched here, under
//! the entry of the issuer.
//!
//! A normal drop parks the database first, and the root of that seal covers its whole log, so the usual search finds a root
//! past the last erase. A lost database has none, nor has one that was dropped in quarantine or that no writer could park. The
//! roots of any ended database can also leave before a pass ran.

use rtdb_reclaim_ledger::deadline::RetirementClock;
use super::{*, searched_step::{Judged, Relative, by_own_entry, by_shared_search, issuer_is_over, nothing_left, relative_gone, roots_remain}};
use rtdb_unit_contract::writer_kind::EndMark;
use rtdb_unit_store::ending::is_closed;
use crate::{passes::collection::current_roots_unbounded, progress::{EraseEvidence, EraseProgress, EraseProgressRecords}};

impl Collector {
    /// Takes the erases of an ended issuer without a root over its living relatives, `members`. A relative still reads files that it
    /// inherited, and it can publish a root over files of an older mask. Only a pass finds and rewrites them, and settles what the
    /// relative owes, also beside a last word. The ledger, the progress and the jobs of the issuer stay while a relative reads them
    /// ([`EndMark::Erases`]).
    ///
    /// An issuer whose end is not recorded can still get its root back, so nothing is concluded without it. A family without a
    /// birth record has lost the key that its records are sealed under.
    pub(super) async fn erase_among_relatives(
        &self, issuer: Uuid, positions: impl Iterator<Item = u64>, scope: Vec<Uuid>, members: Vec<plan::Member>,
    ) -> Result<()> {
        if members.is_empty() || !self.ended(issuer).await? { return Ok(()); }
        let store = self.storage.store().as_ref();
        // Its disposal found no reader and takes the ledger away. Each swap asks for the mark once more.
        if is_closed(store, issuer, EndMark::Erases).await? { return Ok(()); }
        if !self.issuer_lineage_resolved(issuer).await? { return Ok(()); }
        let family = plan::family(issuer, &rtdb_unit_store::lineage::recorded_links(store, [issuer]).await?);
        let (marks, marking) = self.storage.issuer_marks(issuer).await?;
        // The issuer still owes its own end, so the caller keeps each erase as outstanding.
        let mut inventory: BTreeMap<_, _> = positions.map(|at| (at, PassState::Unread)).collect();
        self.erase_over(issuer, &mut inventory, Reach { scope, members, family, marks, marking, issuer_ended: true }).await.map(drop)
    }

    /// Records for each erase of `positions` that waits for its search that nothing is left to search, where that is so.
    ///
    /// Of an issuer that no pass covered nothing is asked, since it gets no receipt either way. Neither is a family without a
    /// birth record, which has lost the key that its records are sealed under.
    pub(super) async fn end_searches(&self, issuer: Uuid, positions: impl Iterator<Item = u64>) -> Result<()> {
        if !self.ended(issuer).await? { return Ok(()); }
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        if !self.issuer_lineage_resolved(issuer).await? { return Ok(()); }
        let records = EraseProgressRecords::new(store, domain);
        for position in positions {
            self.end_position(issuer, position, &records).await?;
        }
        Ok(())
    }

    async fn end_position(&self, issuer: Uuid, position: u64, records: &EraseProgressRecords<'_>) -> Result<()> {
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        let evidence = records.evidence(issuer, position).await?;
        let entry = erase_ledger::entry(store, domain, issuer, position).await?;
        if !searched_step::needs_conclusion(evidence.covered.contains_key(&issuer), evidence.owes_search(issuer, position, &entry)) {
            return Ok(());
        }
        if let Some(relatives) = self.nothing_left_of(issuer, position, &entry, evidence).await? {
            self.storage.record_progress(issuer, &[(position, EraseProgress::NothingLeftToSearch { relatives })]).await?;
        }
        Ok(())
    }

    /// The relatives of `issuer` that can still read its files, where each of them had its files searched and nothing else is
    /// left to search. `None` where something is.
    async fn nothing_left_of(
        &self, issuer: Uuid, position: u64, entry: &erase_ledger::Entry, evidence: EraseEvidence,
    ) -> Result<Option<BTreeSet<[u8; 16]>>> {
        // The issuer is read before its relatives. Without a root no database is born of it any more, so the scope that is read
        // afterwards names each one that reads its files or a parent that such a one is being born of.
        if !self.issuer_exhausted(issuer, position, entry).await? { return Ok(None); }

        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        let (_, subjects) = erase_ledger::subjects(store, domain, issuer, position).await?;
        let (marks, marking) = self.storage.issuer_marks(issuer).await?;
        let record = AuditRecord { store: Arc::clone(&marking), keys: marks.as_ref(), domain, issuer, position };
        let auditor = ErasureAudit::over(&self.storage);
        let mut content = auditor.content_audit(&subjects, &entry.units, evidence.audited, Some(record));
        let erased = Erased { issuer, position, subjects: &subjects, closed_units: &entry.units, rows_owed: entry.rows_owed, leaves_postings: false };
        let judged = self.relatives_searched(&erased, &auditor, &mut content).await;
        // What was read clean is kept, also where a later relative failed.
        content.checkpoint().await?;
        self.tell_unread(issuer, position, entry.erase_by, &content);
        let judged = judged?;
        // A fork that linked during the search is in none of the judgements. Its parent may have lost the root that it was born
        // on since, and then counts as gone. Read after the last judgement, the scope names the fork, and the next pass judges it.
        let again: Vec<_> = ErasePlan::over(&self.storage).scope(issuer).await?.iter().map(Uuid::as_u128).collect();
        Ok(nothing_left(true, issuer.as_u128(), &judged, &again).then(|| {
            judged.iter().filter(|judged| judged.relative == Relative::Searched).map(|judged| judged.database.to_be_bytes()).collect()
        }))
    }

    async fn issuer_exhausted(&self, issuer: Uuid, position: u64, entry: &erase_ledger::Entry) -> Result<bool> {
        let now = self.time.observe().await?;
        let claims_closed = is_closed(self.storage.store().as_ref(), issuer, EndMark::Writers).await?;
        let open_upload = !matches!(
            self.images_through(issuer, issuer, position, now, &entry.units).await?,
            Ok(_) | Err(crate::ImagesHeld::KeyLease)
        );
        let roots = self.roots_left(issuer).await?;
        Ok(issuer_is_over(true, claims_closed, open_upload, roots))
    }

    /// How each relative of the issuer stands to its files. A row that the unit index missed is an incident and fails.
    async fn relatives_searched(
        &self, erased: &Erased<'_>, auditor: &ErasureAudit<'_>, content: &mut audit::ContentAudit<'_>,
    ) -> Result<Vec<Judged>> {
        let plan = ErasePlan::over(&self.storage);
        let mut judged = Vec::new();
        for database in plan.scope(erased.issuer).await?.into_iter().filter(|database| *database != erased.issuer) {
            let relative = self.search_relative(database, erased, &plan, auditor, content).await?;
            judged.push(Judged { database: database.as_u128(), relative });
        }
        Ok(judged)
    }

    async fn search_relative(
        &self, database: Uuid, erased: &Erased<'_>, plan: &ErasePlan<'_>, auditor: &ErasureAudit<'_>, content: &mut audit::ContentAudit<'_>,
    ) -> Result<Relative> {
        if self.relative_released(database).await? { return Ok(Relative::Gone); }
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        if let Some(at) = erase_ledger::resolution(store, domain, database, erased.issuer, erased.position).await?.last {
            return self.relative_entry(database, erased, at).await;
        }
        let found = match plan.member(database).await? {
            Some(reader) => auditor.search_shared(erased, plan, &reader, content).await?,
            None => None,
        };
        by_shared_search(found).map_err(|count| self.found_unnamed(erased, count))
    }

    async fn relative_entry(&self, database: Uuid, erased: &Erased<'_>, at: u64) -> Result<Relative> {
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        let records = EraseProgressRecords::new(store, domain);
        let own = erase_ledger::entry(store, domain, database, at).await?;
        let closes = erased.closed_units.iter().all(|unit| own.units.contains(unit));
        Ok(by_own_entry(closes, records.evidence(database, at).await?.owes_search(database, at, &own)))
    }

    async fn relative_released(&self, database: Uuid) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let settled = CollectionRecords::new(store).disposal_settled(database).await?.is_some();
        let ended_roots = if !settled && self.ended(database).await? {
            Some(self.roots_left(database).await?)
        } else {
            None
        };
        Ok(relative_gone(settled, ended_roots))
    }

    fn found_unnamed(&self, erased: &Erased<'_>, unnamed_files: usize) -> Anomaly {
        let (issuer, position) = (erased.issuer, erased.position);
        let audit = EraseAudit { unnamed_files, ..EraseAudit::default() };
        ErasureIncident::AuditFailed { issuer, position, audit }.raise(self.storage.incidents());
        Anomaly::from_code(crate::errors::ERASE_AUDIT_FAILED,
            format!("A relative of {issuer} still reads rows of a closed unit that the erase at {position} does not name"))
    }

    /// Whether a root of the ended database remains, including a living fork's pin.
    async fn roots_left(&self, database: Uuid) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let retained = current_roots_unbounded(store, database, self.storage.disposed(database).await?).await?;
        let listed = store.list(Some(&rtdb_unit_store::passthrough::Passthrough::roots(database)?)).await?.len();
        Ok(roots_remain(retained.cut.live.len(), retained.pending.len(), retained.birth.is_some(), listed))
    }
}
