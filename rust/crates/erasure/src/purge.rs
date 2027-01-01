//! Evaluate the issuer's purge obligations against ledger evidence.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_erase_ledger::purge::{
    DurableSettlement, LogHold, MissingLine, PurgeEvidence, StoreSurface, SurfaceLine, SurfaceState,
    counted, destroyed_log_line, purge_step as step, purge_w31_step as report_step, router_line,
};
use rtdb_history::settle::{join_line, record_at};
use rtdb_index::{generation::RouterRetirement, kept_total::KeptTotalIdentity};
use rtdb_storage_encoding::coord::{DatabaseId, TimedCut as Cut};
use rtdb_value::timestamp::Timestamp;
use sha2::{Digest, Sha256};

/// Where an erase a typed submit recorded stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErasureState {
    /// Masked at commit at `erased`; its physical purge aims at `target` and is owed by `erase_by`. It stays pending
    /// while any region still holds a copy, the recovery region's included, and while any member of the issuer's fork
    /// family has not purged its own resolution of an erase by unit. The embedded engine keeps the key of an erased row until
    /// its retained floor reaches the erase, and an erase that reached a row stays pending there until then. `family_masked` acknowledges the issuer's
    /// committed family mask. Physical settlement continues to require each member's purge evidence.
    Pending {
        erased: Cut, target: Timestamp, erase_by: Timestamp, family_masked: bool,
        replica_unavailable_regions: BTreeMap<String, Timestamp>,
    },
    /// The database's erase job covered the erase at `erased` and found every regional copy of its punctured keyrings
    /// holding the punctures, with what it recorded and the target and legal bound it was owed by. `observed` is the
    /// record's time: the latest settlement of its lines ([`PurgeEvidence::record_at`]), never earlier than any line's
    /// own evidence.
    Purged {
        erased: Cut, observed: Timestamp, target: Timestamp, erase_by: Timestamp,
        evidence: PurgeEvidence,
    },
    /// The issuer ended before destruction could be proved.
    /// A relative that `may_remain` names published a root since then whose files can still hold erased content. While it names
    /// one, nobody may say that the content is destroyed.
    Unproven {
        erased: Cut, target: Timestamp, erase_by: Timestamp,
        missing: BTreeSet<MissingLine>, may_remain: BTreeMap<DatabaseId, Timestamp>,
    },
}

impl ErasureState {
    /// The issuer's cut and whether its receipt proves physical destruction.
    pub fn attestation(&self) -> (Cut, bool) {
        match self {
            Self::Pending { erased, .. } | Self::Unproven { erased, .. } => (*erased, false),
            Self::Purged { erased, observed, evidence, .. } => (*erased, evidence.attests_destruction(*erased, *observed)),
        }
    }
}

/// Independent evidence for one database. Logging the mask does not destroy a frame or retire an image.
pub struct LogReview {
    pub logged: bool,
    pub frames_destroyed_at: Option<Timestamp>,
    pub images_retired_at: Option<Timestamp>,
}

impl LogReview {
    fn digest_row(&self, database: &DatabaseId) -> Vec<u8> {
        let mut row = database.0.to_vec();
        row.push(u8::from(self.logged));
        for time in [self.frames_destroyed_at, self.images_retired_at] {
            row.push(u8::from(time.is_some()));
            if let Some(at) = time { row.extend(at.0.to_be_bytes()); }
        }
        row
    }
}

/// Facts of a purge that used a durable log and object store.
pub struct DurablePurge<'a> {
    /// One review per database, including loss predecessors. Absence cannot be offset by another member.
    pub logs: BTreeMap<DatabaseId, LogReview>,
    pub log_holds: Vec<LogHold>,
    pub punctured: u64,
    pub landed: &'a BTreeSet<String>,
    pub judged: &'a BTreeSet<String>,
    pub keyrings: [u8; 32],
    pub landings_judged: bool,
    pub recovery_history: bool,
    pub settlement: DurableSettlement,
}

/// Attested facts counted by the common receipt projection.
pub struct PurgeFacts<'a> {
    pub erased: Cut,
    pub databases: Vec<DatabaseId>,
    pub backups: u64,
    pub pages: u64,
    pub derived: u64,
    pub sections: u64,
    pub settled: Option<Timestamp>,
    pub audited: &'a BTreeSet<String>,
    pub routers: &'a BTreeSet<RouterRetirement>,
    /// When the last of `routers` was retired, `None` while any recorded no time; with no router, none is owed.
    pub routers_at: Option<Timestamp>,
    pub kept_totals: BTreeSet<KeptTotalIdentity>,
    pub durable: Option<DurablePurge<'a>>,
    pub family_mask_digest: Option<[u8; 32]>,
}

fn names(set: &BTreeSet<String>) -> impl Iterator<Item = Vec<u8>> + '_ {
    set.iter().map(|name| name.as_bytes().to_vec())
}

fn puncture_state(complete: bool) -> SurfaceState {
    if complete { SurfaceState::Punctured } else { SurfaceState::Pending }
}

impl PurgeFacts<'_> {
    fn digest(&self, tag: &str, parts: impl Iterator<Item = Vec<u8>>) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(format!("rtdb.purge.{tag}.v1").as_bytes());
        hash.update(self.erased.basis.database_id());
        hash.update(self.erased.basis.position().to_be_bytes());
        for part in parts {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
        hash.finalize().into()
    }

    fn surface(
        &self, audit: [u8; 32], surface: StoreSurface, state: SurfaceState,
        deleted: u64, punctured: u64, at: Option<Timestamp>,
    ) -> SurfaceLine {
        let settled = counted(state, at);
        let counts = [
            format!("{surface:?}").into_bytes(), deleted.to_be_bytes().to_vec(), punctured.to_be_bytes().to_vec(),
            settled.map_or_else(Vec::new, |at| at.0.to_be_bytes().to_vec()), audit.to_vec(),
        ];
        SurfaceLine { surface, state, deleted, punctured, digest: self.digest("surface", counts.into_iter()), settled }
    }

    fn key_posture(&self, durable: &DurablePurge<'_>, frames_destroyed: u64) -> [u8; 32] {
        let logged = durable.logs.values().filter(|log| log.logged).count() as u64;
        let images_retired = durable.logs.values().filter(|log| log.images_retired_at.is_some()).count() as u64;
        self.digest("keys", names(durable.landed)
            .chain(std::iter::once(b"judged".to_vec()))
            .chain(names(durable.judged))
            .chain(std::iter::once(logged.to_be_bytes().to_vec()))
            .chain(std::iter::once(frames_destroyed.to_be_bytes().to_vec()))
            .chain(std::iter::once(images_retired.to_be_bytes().to_vec()))
            .chain(durable.logs.iter().map(|(database, review)| review.digest_row(database)))
            .chain(std::iter::once(b"recovery".to_vec()))
            .chain(std::iter::once(durable.keyrings.to_vec())))
    }

    fn reviews_complete(&self, durable: &DurablePurge<'_>) -> bool {
        step::complete_reviews(
            durable.logs.len(), self.databases.len(),
            self.databases.iter().all(|database| durable.logs.contains_key(database)),
            durable.settlement.members.keys().all(|database| durable.logs.contains_key(database)),
        )
    }

    fn storage_lines(&self, audit: [u8; 32], local: Option<Timestamp>) -> (SurfaceLine, SurfaceLine, SurfaceLine, [u8; 32]) {
        match &self.durable {
            Some(durable) => self.durable_lines(durable, audit),
            None => self.local_lines(audit, local),
        }
    }

    /// The lines of a purge without a durable log. Its files are gone once the memory settled and the image was replaced.
    fn local_lines(&self, audit: [u8; 32], local: Option<Timestamp>) -> (SurfaceLine, SurfaceLine, SurfaceLine, [u8; 32]) {
        let line = |surface, deleted, at| self.surface(audit, surface, SurfaceState::Deleted, deleted, 0, at);
        let removed = self.settled.map(|memory| {
            local.map_or(memory, |at| Timestamp(step::local_file_time(memory.0, at.0)))
        });
        let posture = match local {
            Some(at) => self.digest("keys", [b"local-files".to_vec(), at.0.to_be_bytes().to_vec()].into_iter()),
            None => self.digest("keys", std::iter::once(b"volatile".to_vec())),
        };
        (
            line(StoreSurface::Log, 0, removed),
            line(StoreSurface::Objects, 0, removed),
            line(StoreSurface::Backups, self.backups, removed),
            posture,
        )
    }

    fn durable_lines(&self, durable: &DurablePurge<'_>, audit: [u8; 32]) -> (SurfaceLine, SurfaceLine, SurfaceLine, [u8; 32]) {
        let line = |surface, state, deleted, punctured, at| self.surface(audit, surface, state, deleted, punctured, at);
        let complete = self.reviews_complete(durable);
        let frames_destroyed = durable.logs.values().filter(|log| log.frames_destroyed_at.is_some()).count() as u64;
        let frames_at = record_at(durable.logs.values().map(|log| log.frames_destroyed_at));
        let retired_at = record_at(durable.logs.values().map(|log| log.images_retired_at));
        let logged_all = durable.logs.values().all(|log| log.logged);
        let objects_state = puncture_state(step::objects_punctured(complete, durable.landings_judged, retired_at.is_some()));
        let key_posture = self.key_posture(durable, frames_destroyed);
        // Superseded objects, backups and the Replica line are punctured only once every database's images
        // retired, after the passing audit.
        let images_at = join_line(self.settled, retired_at);
        let log = match step::log_time(complete, logged_all, frames_at.map(|at| at.0)).map(Timestamp) {
            Some(at) => destroyed_log_line(self.erased, audit, key_posture, &self.databases, at),
            None => line(StoreSurface::Log, SurfaceState::Pending, 0, frames_destroyed, None),
        };
        (log,
            line(StoreSurface::Objects, objects_state, 0, durable.punctured, images_at),
            line(StoreSurface::Backups, objects_state, self.backups, 0, images_at),
            key_posture)
    }

    fn replica(&self, durable: &DurablePurge<'_>, audit: [u8; 32], objects: &SurfaceLine, key_posture: [u8; 32]) -> SurfaceLine {
        let logged = durable.logs.values().filter(|log| log.logged).count() as u64;
        let state = puncture_state(step::replica_punctured(
            objects.state == SurfaceState::Punctured, durable.logs.values().all(|log| log.logged),
        ));
        let mut replica = self.surface(audit, StoreSurface::Replica, state, 0, durable.punctured, objects.settled);
        replica.digest = self.digest("replica", [
            replica.digest.to_vec(), key_posture.to_vec(), logged.to_be_bytes().to_vec(),
        ].into_iter());
        replica
    }

    /// Each digest binds the issuing database, erase position and the ordered facts the line counts.
    pub fn evidence(self) -> PurgeEvidence {
        self.evidence_at_local_barrier(None)
    }

    /// Date the local file surfaces at the later of memory settlement and the
    /// post-publication witness. A local barrier confers no pool attestation.
    pub fn evidence_at_local_barrier(self, local: Option<Timestamp>) -> PurgeEvidence {
        let audit = self.digest("audit", names(self.audited));
        let (log, objects, backups, key_posture) = self.storage_lines(audit, local);
        // Local pages and derived sections can survive in the old image
        // until that same replacement. Head masking remains a logical fact.
        let physical = report_step::physical_time(
            self.durable.is_some(), objects.settled.map(|at| at.0), self.settled.map(|at| at.0),
        ).map(Timestamp);
        let mut surfaces = vec![
            self.surface(audit, StoreSurface::Pages, SurfaceState::Deleted, self.pages, 0, physical),
            log, objects.clone(), backups,
            self.surface(audit, StoreSurface::Derived, SurfaceState::Deleted, self.derived, 0, physical),
            self.surface(audit, StoreSurface::IndexSections, SurfaceState::Deleted, self.sections, 0, physical),
            // The erase mask hides the erased versions in the head index from the erase's commit on.
            self.surface(audit, StoreSurface::IndexHead, SurfaceState::Deleted, 0, 0, Some(self.erased.system_time)),
        ];
        self.append_recovery_and_routers(&mut surfaces, audit, &objects, key_posture);
        let (durable_settlement, log_holds) = self.durable
            .map_or_else(Default::default, |durable| (Some(durable.settlement), durable.log_holds));
        PurgeEvidence {
            surfaces, key_posture, databases: self.databases, audit, kept_totals: self.kept_totals,
            durable_settlement, log_holds, lost_regions: Vec::new(), erasure_assurance: None,
            family_mask_digest: self.family_mask_digest,
            retired: None,
        }
    }

    fn append_recovery_and_routers(
        &self, surfaces: &mut Vec<SurfaceLine>, audit: [u8; 32], objects: &SurfaceLine, key_posture: [u8; 32],
    ) {
        if let Some(durable) = self.durable.as_ref().filter(|durable| durable.recovery_history) {
            surfaces.push(self.replica(durable, audit, objects, key_posture));
        }
        if !self.routers.is_empty() {
            surfaces.push(router_line(self.erased, audit, self.routers_at, self.routers.iter().map(|retirement| retirement.model)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_erase_ledger::purge::{DestroyedLostRegion, MemberDischarge, PurgeReport, Retirement};

    /// P5-10-log-frame-destruction: a logged puncture is not destruction, and the Replica line keeps its own evidence.
    #[test]
    fn each_line_settles_only_on_its_own_destruction_evidence() {
        let none = BTreeSet::new();
        let routers = BTreeSet::new();
        let lines = |logged, frames_destroyed, images_retired| {
            let evidence = facts(&none, &routers, logged, frames_destroyed, images_retired, Some(Timestamp(85)), Some(Timestamp(95))).evidence();
            let state = |surface| evidence.surfaces.iter().find(|line| line.surface == surface).map(|line| (line.state, line.settled.is_some()));
            [StoreSurface::Log, StoreSurface::Objects, StoreSurface::Replica].map(state)
        };
        let (pending, punctured) = (Some((SurfaceState::Pending, false)), Some((SurfaceState::Punctured, true)));
        assert_eq!(lines(2, 1, 2), [pending, punctured, punctured]);
        assert_eq!(lines(1, 2, 2), [pending, punctured, pending]);
        assert_eq!(lines(2, 2, 2), [punctured, punctured, punctured]);
        assert_eq!(lines(2, 2, 1), [punctured, pending, pending], "one database still stores a census page from before the erase");
    }

    fn facts<'a>(
        none: &'a BTreeSet<String>, routers: &'a BTreeSet<RouterRetirement>, logged: u64, frames_destroyed: u64, images_retired: u64,
        frames_destroyed_at: Option<Timestamp>, images_retired_at: Option<Timestamp>,
    ) -> PurgeFacts<'a> {
        PurgeFacts {
            erased: Cut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 7), system_time: Timestamp(10) },
            databases: vec![DatabaseId([1; 16]), DatabaseId([2; 16])], backups: 0, pages: 0, derived: 0, sections: 0,
            settled: Some(Timestamp(80)), audited: none, routers, routers_at: None, kept_totals: BTreeSet::new(),
            durable: Some(DurablePurge {
                logs: (1..=2u64).map(|id| (DatabaseId([id as u8; 16]), LogReview {
                    logged: id <= logged,
                    frames_destroyed_at: frames_destroyed_at.filter(|_| id <= frames_destroyed),
                    images_retired_at: images_retired_at.filter(|_| id <= images_retired),
                })).collect(),
                log_holds: Vec::new(), punctured: 1, landed: none, judged: none, keyrings: [0; 32],
                landings_judged: true, recovery_history: true,
                settlement: DurableSettlement {
                    members: [(DatabaseId([1; 16]), MemberDischarge::CoveredThrough(7))].into(),
                    key_shredded_positions: [7].into(),
                },
            }),
            family_mask_digest: Some([2; 32]),
        }
    }

    #[test]
    fn archive_decode_preserves_retirement_and_refuses_normalization() {
        let none = BTreeSet::new();
        let routers = BTreeSet::new();
        let purge = facts(&none, &routers, 2, 2, 2, Some(Timestamp(85)), Some(Timestamp(95)));
        let erased = purge.erased;
        let mut evidence = purge.evidence();
        let total = KeptTotalIdentity {
            database: [1; 16], table: rtdb_storage_encoding::id::TableRef::new("app", "events"),
            index: "by_place".into(), generation: 1, projection: [7; 32],
        };
        evidence.kept_totals.insert(total.clone());
        evidence.retired = Some(Retirement { floor: 8, digest: [9; 32] });
        let value = serde_json::to_value(&evidence).unwrap();
        assert_eq!(serde_json::from_value::<PurgeEvidence>(value.clone()).unwrap(), evidence);
        for positions in [[7, 7], [8, 7]] {
            let mut bad = value.clone();
            bad["durable_settlement"]["key_shredded_positions"] = serde_json::json!(positions);
            assert!(serde_json::from_value::<PurgeEvidence>(bad).is_err());
        }
        let mut bad = value;
        bad["kept_totals"] = serde_json::json!([total, total]);
        assert!(serde_json::from_value::<PurgeEvidence>(bad).is_err());
        evidence.retired.as_mut().unwrap().floor = 7;
        assert_eq!(evidence.report_at(erased, Timestamp(95)), None);
        evidence.retired = None;
        evidence.kept_totals.insert(KeptTotalIdentity { database: [0; 16], ..total });
        assert_eq!(evidence.report_at(erased, Timestamp(95)), None);
    }

    #[test]
    fn pending_and_unproven_never_attest_destruction() {
        let erased = Cut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 7), system_time: Timestamp(10) };
        let target = Timestamp(80);
        let erase_by = Timestamp(100);
        let pending = ErasureState::Pending {
            erased, target, erase_by, family_masked: true, replica_unavailable_regions: BTreeMap::new(),
        };
        let unproven = ErasureState::Unproven {
            erased, target, erase_by, missing: [MissingLine::Audit].into(), may_remain: BTreeMap::new(),
        };
        assert_eq!(pending.attestation(), (erased, false));
        assert_eq!(unproven.attestation(), (erased, false));
    }

    #[test]
    fn destruction_requires_attested_custody_and_a_complete_durable_report() {
        use rtdb_domain::erasure_assurance::ErasureAssurance;
        let none = BTreeSet::new();
        let routers = BTreeSet::new();
        let purge = |frames| facts(&none, &routers, 2, frames, 2, Some(Timestamp(85)), Some(Timestamp(95)));
        let erased = purge(2).erased;
        let destroyed = |report: &PurgeEvidence| report.attests_destruction(erased, Timestamp(100));
        let mut complete = purge(2).evidence();
        assert!(!destroyed(&complete));
        complete.erasure_assurance = Some(ErasureAssurance::Local);
        assert!(!destroyed(&complete));
        complete.erasure_assurance = Some(ErasureAssurance::DistributedAttested);
        assert!(destroyed(&complete));
        let mut pending = purge(1).evidence();
        pending.erasure_assurance = complete.erasure_assurance;
        assert!(!destroyed(&pending));
        complete.family_mask_digest = None;
        assert!(!destroyed(&complete));
    }

    #[test]
    fn report_binds_the_cut_and_both_inventories_even_after_reconstruction() {
        let none = BTreeSet::new();
        let routers = BTreeSet::new();
        let purge = |frames| facts(&none, &routers, 2, frames, 2, Some(Timestamp(85)), Some(Timestamp(95)));
        let erased = purge(2).erased;
        let observed = Timestamp(100);
        let mut open = purge(1).evidence();
        assert_eq!(open.report_at(erased, observed), Some(PurgeReport::Pending));
        open.family_mask_digest = None;
        assert_eq!(open.report_at(erased, observed), None);
        let mut evidence = purge(2).evidence();
        assert_eq!(evidence.report_at(erased, observed), Some(PurgeReport::Durable(Timestamp(95))));
        evidence.lost_regions.push(DestroyedLostRegion {
            cell: "cell".into(), region: "west".into(), loss: [3; 16], recorded_at: observed, statement: [4; 32],
        });
        assert_eq!(evidence.report_at(erased, observed), Some(PurgeReport::Durable(observed)));
        assert_eq!(evidence.report_at(erased, Timestamp(99)), None);
        evidence.audit = [7; 32];
        assert_eq!(evidence.report_at(erased, observed), None);

        let mut local = purge(2);
        local.durable = None;
        local.family_mask_digest = None;
        let mut volatile = local.evidence();
        assert_eq!(volatile.report_at(erased, observed), Some(PurgeReport::Volatile(Timestamp(80))));
        volatile.lost_regions = evidence.lost_regions;
        assert_eq!(volatile.report_at(erased, observed), None);
    }

    #[test]
    fn equal_log_counts_cannot_replace_a_missing_database() {
        let none = BTreeSet::new();
        let routers = BTreeSet::new();
        let mut purge = facts(&none, &routers, 2, 2, 2, Some(Timestamp(85)), Some(Timestamp(95)));
        let logs = &mut purge.durable.as_mut().unwrap().logs;
        let other = logs.remove(&DatabaseId([2; 16])).unwrap();
        logs.insert(DatabaseId([3; 16]), other);
        assert_eq!(purge.evidence().record_at(), None);
    }

    /// The purge is dated by the latest proof of its lines and waits for every one: frames destroyed and images retired
    /// after the passing audit date it, and a settled line that recorded no time keeps it owed.
    #[test]
    fn the_purge_waits_for_every_line_and_is_dated_by_the_latest_proof() {
        let none = BTreeSet::new();
        let routers = BTreeSet::new();
        let at = |frames, images| facts(&none, &routers, 2, 2, 2, frames, images).evidence().record_at();
        assert_eq!(at(Some(Timestamp(85)), Some(Timestamp(95))), Some(Timestamp(95)));
        assert_eq!(at(Some(Timestamp(99)), Some(Timestamp(95))), Some(Timestamp(99)), "the frames were destroyed last");
        assert_eq!(at(Some(Timestamp(20)), Some(Timestamp(30))), Some(Timestamp(80)), "never before the passing audit");
        assert_eq!(at(None, Some(Timestamp(95))), None, "a destruction that recorded no time is owed");
        assert_eq!(facts(&none, &routers, 2, 1, 2, Some(Timestamp(85)), Some(Timestamp(95))).evidence().record_at(), None,
            "a pending Log line is owed");
        assert_eq!(record_at([]), Some(Timestamp(0)));
    }
}
