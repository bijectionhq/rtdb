//! A create-only retirement journal on one issuer's erase ledger.

use std::collections::BTreeSet;
use std::time::Duration;

use bytes::Bytes;
use rtdb_blob::{CreateOutcome, Dated, ReplaceOutcome, Tag, key::ObjectKey};
use rtdb_fold_core::erasure::ErasedSubjects;
use rtdb_log::Witnessed;
use rtdb_reclaim::decide_retired_erase;
use rtdb_typed::purge::{StoreSurface, router_line};
use rtdb_store::ObjectRead;
use rtdb_unit_store::{retirement::ObjectRetirement, unit_store::UnitStore};
use rtdb_value::{error::{Anomaly, Result}, format_tag, timestamp::Timestamp, key_id::PurgedGenerations};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    erase_ledger::{self, Entry},
    purge_archive::ArchivedPurge,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod window;

pub use record::Retirement;
pub(crate) use record::{entries, through};

const RECORD: &[u8] = format_tag::named(b"rtdb/erase-retirement/v1\0");
const HEAD: &[u8] = format_tag::named(b"rtdb/erase-retirement-head/v1\0");

/// A checked next journal entry, bound to its own issuer and previous retirement commitment.
pub struct EligibleRetirement {
    issuer: Uuid,
    previous: Option<Retirement>,
    record: Retirement,
    generations: PurgedGenerations,
    windows: RetirementWindows,
    keeper_lower: Timestamp,
}

/// Irreversible authority that must survive removal of exact-unit digests and historical subject selectors.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Head {
    retirement: Retirement,
    generations: PurgedGenerations,
    #[serde(default = "RetirementWindows::unknown_history")]
    windows: RetirementWindows,
    retired_through: Option<Timestamp>,
}

/// Binding admission evidence read atomically with the position frontier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetirementFrontier {
    pub record: Retirement,
    pub windows: RetirementWindows,
    pub retired_through: Option<Timestamp>,
}

/// History-wide extrema of the retirement policy used by an issuer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetirementWindows {
    pub w_floor: Duration,
    pub skew_ceil: Duration,
}

impl RetirementWindows {
    pub fn from_config(windows: Windows) -> Self {
        Self { w_floor: windows.witness, skew_ceil: windows.skew }
    }

    pub fn join(self, other: Self) -> Self {
        Self { w_floor: self.w_floor.min(other.w_floor), skew_ceil: self.skew_ceil.max(other.skew_ceil) }
    }

    fn unknown_history() -> Self {
        // A pre-CU1 retirement head has no recorded extrema. Keep its proposal horizon closed.
        Self { w_floor: Duration::ZERO, skew_ceil: Duration::MAX }
    }
}

/// The service's maximum old-witness lifetime, maximum decision lease, and its skew allowance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Windows {
    pub witness: Duration,
    pub decision: Duration,
    pub skew: Duration,
}

impl Windows {
    fn elapsed(self, entry: &Entry, lower: Timestamp) -> bool {
        // Under CU1, the latest admissible mint before the erase is t_e + MINT_SKEW.
        // The proposal horizon consumes the same MINT_SKEW, giving t_e + witness as the upper expiry bound.
        entry.inflight().is_ok_and(|inflight| window::elapsed(entry.t_e.0, lower.0, self.witness.as_micros(),
            self.decision.as_micros() + self.skew.as_micros(), inflight.deadline(entry.t_e).0))
    }

    /// From when an entry that still stands waits too long: every window is over, and so is the deadline of the erase, by
    /// which its receipt has to settle.
    pub fn due(self, entry: &Entry) -> Timestamp {
        let inflight = entry.inflight().map_or(entry.t_e, |inflight| inflight.deadline(entry.t_e));
        Timestamp(window::due(entry.t_e.0, self.witness.as_micros(), self.decision.saturating_add(self.skew).as_micros(),
            inflight.0, entry.erase_by.0))
    }
}

/// Checked startup authority for both retirement setters.
///
/// A retired entry takes its units and its rows out of every memory. That a unit stays refused and no erased row comes back then
/// rests on these conditions, and each one has its check:
/// - The producers scan the family for the subjects of an erase and adopt unit bindings. [`Self::authorize`] asks that the
///   configuration declares both. It can't see whether they do it: whoever sets the configuration answers for that.
/// - The receipt of the erase is settled, and the witness, decision and skew windows are over ([`retire_through`],
///   `Windows::elapsed`).
/// - Older cursors, guards and restores are refused, since the entry that they would need is gone ([`require_basis`],
///   [`require_lineage_basis`], `ForkHistory::require_named_erases`).
/// - Each unit of the entry is in the [runs](crate::closed_units) before the entry goes, and an answer comes only from runs that
///   reach every retired entry (`HeldBy::ClosedUnits`, CLOSED-4, 8 and 12).
/// - An opening leaves rows of settled erases out only for a root that is proved to hold nothing of them
///   ([`RootPastErases`](crate::settled::RootPastErases)). An opening from a recovery point takes them for missing.
/// - Whoever takes a new version asks [`closes_one`](crate::erase_ledger::closes_one). It never guesses: a unit is refused as
///   not known until the page was read, and the repeat finds the answer (CLOSED-13 to 19).
/// - `LineageErasures::closes_in_memory`, `closed_units` and `closes_dependency` are for readers of what stands, which each root
///   reflects before the entry goes. A new caller of them, or of `closes`, is refused by the shell `retirement-gate` until
///   somebody reads it.
/// - The rights and the guards of a write are judged before it is told of a unit (shells `erased-units`, `staged-publication`).
///
/// A recovery image is judged by its own closures alone (`birth_closures`), never by the runs. An image from before a retired erase
/// doesn't know of it. So whoever lets the erase of a family retire must bring that evidence to the image first.
///
/// Four of these are open (`OPEN_CONDITIONS`). Until each one is closed nothing gets this authority, and a start whose
/// configuration sets `domainStorage.eraseRetirement` is refused.
///
/// ```compile_fail,E0616
/// fn windows(enabled: rtdb_erase_ledger::retirement::EnabledRetirement) { let _ = enabled.0; }
/// ```
#[derive(Clone, Copy, Debug)]
pub struct EnabledRetirement(Windows);

/// What has to be closed before an erase may retire. A row leaves by the commit that closes it, and by nothing else.
const OPEN_CONDITIONS: &[&str] = &[
    "that the receipt is settled and the witness, decision and skew windows are over is not proved yet",
    "that older cursors, guards and restores are refused is not proved yet",
    "a recovery image is judged by its own closures and never by the runs of closed units",
    "the producers are only declared in the configuration, and nothing checks what they do",
];

impl EnabledRetirement {
    pub fn authorize(windows: Windows, producers: &BTreeSet<String>) -> Result<Self> {
        if !producers.contains("typed.unit-binding-adoption") {
            return Err(Anomaly::from_code(rtdb_format::errors::FORMAT_UNSUPPORTED,
                "Erase retirement requires the unit binding adoption producer"));
        }
        match OPEN_CONDITIONS {
            [] => Ok(Self(windows)),
            open => Err(Anomaly::from_code(rtdb_format::errors::FORMAT_UNSUPPORTED, format!(
                "Erase retirement is not available yet. Remove domainStorage.eraseRetirement from the configuration. Still open: {}",
                open.join("; ")))),
        }
    }

    /// The authority for a test of the retirement itself, which [`Self::authorize`] does not give yet.
    #[cfg(any(test, feature = "test-support"))]
    pub fn for_test(windows: Windows) -> Self { Self(windows) }

    pub fn windows(self) -> Windows { self.0 }
}

pub fn erase_retired() -> Anomaly {
    Anomaly::from_code(crate::errors::ERASE_RETIRED, "The operation needs retired erase evidence; re-plan at a current basis")
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::ERASE_LEDGER, "The erase retirement journal is inconsistent")
}

fn record_prefix(domain: &str, issuer: Uuid) -> Result<ObjectKey> {
    rtdb_log::terminal_register::component("domain", domain)?;
    Ok(ObjectKey::new(format!("lineage/{}/erase-retirement/{domain}", issuer.simple()))?)
}

fn record_key(domain: &str, issuer: Uuid, position: u64) -> Result<ObjectKey> {
    Ok(record_prefix(domain, issuer)?.join(&ObjectKey::new(format!("{position:016x}"))?)?)
}

fn head_key(domain: &str, issuer: Uuid) -> Result<ObjectKey> {
    Ok(record_prefix(domain, issuer)?.join(&ObjectKey::new("head")?)?)
}

fn decode(bytes: &[u8]) -> Result<Retirement> {
    let record: Retirement = rtdb_value::cbor_record::decode(format_tag::body(RECORD, bytes).ok_or_else(invalid)?).map_err(|_| invalid())?;
    if !head_step::record_floor_valid(record.through, record.floor) { return Err(invalid()); }
    Ok(record)
}

fn encode(record: &Retirement) -> Result<Bytes> {
    let mut bytes = RECORD.to_vec();
    ciborium::into_writer(record, &mut bytes).map_err(|_| invalid())?;
    Ok(Bytes::from(bytes))
}

async fn stored_record(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<Option<Retirement>> {
    let key = record_key(domain, issuer, position)?;
    let bytes = match store.read_object(&key, ObjectRead::Fresh).await {
        Ok(bytes) => bytes,
        Err(rtdb_blob::error::Error::MissingObject(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let record = decode(&bytes)?;
    if record.through != position {
        return Err(invalid());
    }
    Ok(Some(record))
}

/// Reads the retirement record for this exact position, even while physical removal is pending.
pub async fn at(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<Option<Retirement>> {
    match head_step::locate(frontier(store, domain, issuer).await?, position) {
        head_step::Lookup::Head(record) => Ok(Some(record)),
        head_step::Lookup::Earlier(at) => stored_record(store, domain, issuer, at).await,
        head_step::Lookup::Outside => Ok(None),
    }
}

/// Whether the erase at `position` is retired. Entries retire in order, so each one up to the head is. That stays so, because the head
/// only moves up.
pub async fn is_retired(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<bool> {
    Ok(head_step::reached(frontier(store, domain, issuer).await?, position))
}

async fn observed_head(store: &UnitStore, key: &ObjectKey) -> Result<Option<(Head, Tag)>> {
    store.get_tagged(key).await?.map(|(bytes, tag)| {
        let head: Head = rtdb_value::cbor_record::decode(format_tag::body(HEAD, &bytes).ok_or_else(invalid)?).map_err(|_| invalid())?;
        if !head_step::record_floor_valid(head.retirement.through, head.retirement.floor) { return Err(invalid()); }
        Ok((head, tag))
    }).transpose()
}

/// The last certified position, including entries whose objects have already been removed.
pub async fn frontier(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<Option<Retirement>> {
    Ok(admission_frontier(store, domain, issuer).await?.map(|frontier| frontier.record))
}

/// Reads the committed frontier, its keeper-witnessed time and policy extrema from the same head.
pub async fn admission_frontier(
    store: &UnitStore, domain: &str, issuer: Uuid,
) -> Result<Option<RetirementFrontier>> {
    Ok(observed_head(store, &head_key(domain, issuer)?).await?.map(|(head, _)| RetirementFrontier {
        record: head.retirement, windows: head.windows, retired_through: head.retired_through,
    }))
}

/// Durable generation floor constraints carried out of the retired entries.
pub async fn generations(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<PurgedGenerations> {
    Ok(observed_head(store, &head_key(domain, issuer)?).await?.map(|(head, _)| head.generations).unwrap_or_default())
}

/// An exact position required by a caller must still have its ledger evidence.
pub async fn require_entry(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<()> {
    if at(store, domain, issuer, position).await?.is_some() {
        return Err(erase_retired());
    }
    Ok(())
}

/// A basis for work requiring ledger history must be above the retired prefix.
pub async fn require_basis(store: &UnitStore, domain: &str, issuer: Uuid, basis: u64) -> Result<()> {
    if head_step::reached(frontier(store, domain, issuer).await?, basis) {
        return Err(erase_retired());
    }
    Ok(())
}

/// Checks a historical basis on its own and every source line it can reach.
pub async fn require_lineage_basis(store: &UnitStore, domain: &str, database: Uuid, basis: u64) -> Result<()> {
    require_basis(store, domain, database, basis).await?;
    let mut ancestry = rtdb_lineage::lineage::Ancestry::of(store, database);
    while let Some(inherited) = ancestry.parent().await? {
        if basis > inherited.through { break; }
        require_basis(store, domain, inherited.birth.database, basis).await?;
    }
    Ok(())
}

/// Whether `archive` settles exactly this entry, its subjects and its routers included.
pub fn is_covered(issuer: Uuid, position: u64, entry: &Entry, subjects: &ErasedSubjects, archive: &ArchivedPurge) -> bool {
    settled_mask(issuer, position, entry, subjects, archive).is_some()
}

/// Checks the next ordinary erase without consulting history roots.
pub fn retire_through(
    issuer: Uuid, position: u64, entry: &Entry, subjects: &ErasedSubjects, archive: Option<&ArchivedPurge>,
    enabled: EnabledRetirement, now: Witnessed, previous: Option<Retirement>,
) -> Option<EligibleRetirement> {
    let mask = settled_mask(issuer, position, entry, subjects, archive?)?;
    ordinary_retirement(issuer, position, entry, mask, enabled.windows(), now.lower(), previous)
}

fn settled_mask(
    issuer: Uuid, position: u64, entry: &Entry, subjects: &ErasedSubjects, archive: &ArchivedPurge,
) -> Option<[u8; 32]> {
    let mask = erase_ledger::family_mask_digest(issuer, &entry.units, subjects);
    let ok = head_step::settled_mask_admitted(
        archive.erased.basis.database_id() == *issuer.as_bytes(),
        archive.erased.basis.position() == position,
        archive.is_settled(),
        archive.covers(entry),
        routers_settled(subjects, archive),
        archive.evidence.family_mask_digest == Some(mask),
    );
    ok.then_some(mask)
}

fn routers_settled(subjects: &ErasedSubjects, archive: &ArchivedPurge) -> bool {
    // The mask still names the training units here. Once retired, the
    // archive alone cannot distinguish an omitted line from zero work.
    let models = subjects.reach(&rtdb_index::generation::router_models_table());
    let routers = archive.evidence.surfaces.iter().find(|line| line.surface == StoreSurface::IndexRouters);
    let line_matches = match (&models, routers) {
        (Some(models), Some(line)) => *line == router_line(archive.erased, archive.evidence.audit, line.settled, models.keys().copied()),
        _ => false,
    };
    head_step::router_evidence_matches(models.is_some(), routers.is_some(), line_matches)
}

fn ordinary_retirement(
    issuer: Uuid, position: u64, entry: &Entry, mask: [u8; 32], windows: Windows, lower: Timestamp,
    previous: Option<Retirement>,
) -> Option<EligibleRetirement> {
    let units: BTreeSet<_> = entry.units.iter().copied().collect();
    // Keep the commitment identical if an earlier collector staged the journal record before updating its head.
    let mut digest = Sha256::new();
    digest.update(b"rtdb.erase-retirement.v1\0");
    digest.update(issuer.as_bytes());
    digest.update(previous.map_or([0; 32], |record| record.digest));
    digest.update(position.to_be_bytes());
    digest.update(mask);
    digest.update((units.len() as u64).to_be_bytes());
    for unit in units {
        digest.update(unit);
    }
    eligible(issuer, position, entry, digest.finalize().into(), windows, lower, previous)
}

fn eligible(
    issuer: Uuid, position: u64, entry: &Entry, digest: [u8; 32], windows: Windows, lower: Timestamp,
    previous: Option<Retirement>,
) -> Option<EligibleRetirement> {
    if !windows.elapsed(entry, lower) { return None; }
    // An entry that is missing before this one keeps the count short, so every reader goes on refusing the ledger.
    let (floor, entries) = window::following(previous.map(|record| (record.through, record.entries)), position, entry.number)?;
    Some(EligibleRetirement {
        issuer, previous, record: Retirement { through: position, floor, digest, entries },
        generations: entry.purged_generations.clone(),
        windows: RetirementWindows::from_config(windows), keeper_lower: lower,
    })
}

async fn stage_record(store: &UnitStore, domain: &str, issuer: Uuid, record: Retirement) -> Result<Retirement> {
    let key = record_key(domain, issuer, record.through)?;
    match store.create(&key, encode(&record)?).await? {
        CreateOutcome::Created(_) => Ok(record),
        CreateOutcome::Occupied => stored_record(store, domain, issuer, record.through).await?
            .filter(|winner| winner.digest == record.digest).ok_or_else(invalid),
    }
}

/// Publishes a record for the next eligible entry. Readers begin refusing it as soon as the record lands.
pub async fn publish(store: &UnitStore, domain: &str, eligible: EligibleRetirement) -> Result<Retirement> {
    if rtdb_buggify::buggify!("erase_ledger.retirement.yield_before_publish", 120_000) {
        rtdb_effects::yield_now().await;
    }
    let EligibleRetirement { issuer, previous, record, mut generations, mut windows, keeper_lower } = eligible;
    if let Some(record) = at(store, domain, issuer, record.through).await? { return Ok(record); }
    let head = head_key(domain, issuer)?;
    let observed = observed_head(store, &head).await?;
    if observed.as_ref().map(|(head, _)| head.retirement) != previous { return Err(erase_retired()); }
    let record = stage_record(store, domain, issuer, record).await?;
    if !head_step::advances(observed.as_ref().map(|(head, _)| head.retirement), record) { return Err(invalid()); }
    let mut retired_through = Some(keeper_lower);
    if let Some((old, _)) = &observed {
        retired_through = retired_through.max(old.retired_through);
        generations.join(&old.generations);
        windows = windows.join(old.windows);
    }
    let mut body = HEAD.to_vec();
    // This swap makes the entry retired. Its policy moves in the same swap, before any deletion.
    ciborium::into_writer(&Head { retirement: record, generations, windows, retired_through }, &mut body).map_err(|_| invalid())?;
    let bytes = Bytes::from(body);
    let advanced = swap_head(store, head, observed.map(|(_, tag)| tag), bytes).await?;
    if advanced { Ok(record) } else { at(store, domain, issuer, record.through).await?.ok_or_else(erase_retired) }
}

async fn swap_head(store: &UnitStore, head: ObjectKey, observed: Option<Tag>, bytes: Bytes) -> Result<bool> {
    Ok(match observed {
        Some(tag) => matches!(store.replace(&head, &tag, bytes).await?, ReplaceOutcome::Replaced(_)),
        None => matches!(store.create(&head, bytes).await?, CreateOutcome::Created(_)),
    })
}

/// Moves the frontier of `issuer` to its next erase, at `position`, without the evidence that a collection needs. The entry stays.
#[cfg(any(test, feature = "test-support"))]
pub async fn retire_for_test(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<Retirement> {
    let previous = frontier(store, domain, issuer).await?;
    let record = Retirement { through: position, floor: position + 1, digest: [0; 32], entries: entries(previous) + 1 };
    publish(store, domain, EligibleRetirement {
        issuer, previous, record, generations: PurgedGenerations::default(), keeper_lower: Timestamp(0),
        windows: RetirementWindows { w_floor: Duration::ZERO, skew_ceil: Duration::ZERO },
    }).await
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use rtdb_typed::purge::{DurableSettlement, MemberDischarge, PurgeEvidence, SurfaceLine, SurfaceState, destroyed_log_line};
    use rtdb_value::coord::{Cut, DatabaseId, TimedCut};

    const WINDOWS: RetirementWindows = RetirementWindows {
        w_floor: Duration::from_secs(12), skew_ceil: Duration::from_secs(2),
    };

    /// Moves the frontier of `issuer` to `record` without the evidence that a collection needs.
    pub(crate) async fn plant(store: &UnitStore, domain: &str, issuer: Uuid, previous: Option<Retirement>, record: Retirement) {
        let eligible = EligibleRetirement {
            issuer, previous, record, generations: PurgedGenerations::default(), windows: WINDOWS, keeper_lower: Timestamp(100),
        };
        assert_eq!(publish(store, domain, eligible).await.unwrap(), record);
    }

    #[test]
    fn a_retirement_is_due_after_its_windows_its_captures_and_its_deadline() {
        let (mut entry, _) = archived(Uuid::from_u128(1), 8);
        let hours = |hours: u64| Duration::from_secs(hours * 3_600);
        let windows = |witness, decision| Windows { witness: hours(witness), decision: hours(decision), skew: hours(1) };
        let after = |hours: i64| Timestamp(entry.t_e.0 + hours * 3_600_000_000);
        let [captures, witness, decision, deadline] = [1, 3, 5, 9].map(after);
        assert_eq!(windows(0, 0).due(&entry), captures);
        assert_eq!(windows(3, 0).due(&entry), witness);
        assert_eq!(windows(3, 4).due(&entry), decision);
        entry.erase_by = deadline;
        assert_eq!(windows(3, 4).due(&entry), deadline);
    }

    fn archived(issuer: Uuid, position: u64) -> (Entry, ArchivedPurge) {
        let database = DatabaseId::from_uuid(issuer);
        let entry = Entry {
            number: 1, erase_ordinals: [2, 7].into(), tables: vec![], t_e: Timestamp(10), erase_by: Timestamp(60), scope: vec![database.0], recovery_bucket: None,
            inflight_micros: 3_600_000_000, units: vec![[8; 32]], resolves: vec![], rows_owed: false, part_of: None,
            purged_generations: Default::default(), kept_totals: BTreeSet::new(),
            custody_edep: None, page_set: 0, retained_copies: 0, requested_at: None,
        };
        let erased = TimedCut { basis: Cut::new(database.0, position), system_time: entry.t_e };
        let receipt = ArchivedPurge {
            requested_at: None, recovery_bucket: entry.recovery_bucket.clone(), erase_ordinals: entry.erase_ordinals.clone(), erased,
            observed: Timestamp(20), target: Timestamp(40), erase_by: entry.erase_by,
            evidence: PurgeEvidence {
                surfaces: StoreSurface::BASE.into_iter().map(|surface| if surface == StoreSurface::Log {
                    destroyed_log_line(erased, [5; 32], [4; 32], &[database], Timestamp(20))
                } else { SurfaceLine {
                    surface, state: match surface {
                        StoreSurface::Objects | StoreSurface::Backups | StoreSurface::Replica => SurfaceState::Punctured,
                        _ => SurfaceState::Deleted,
                    }, deleted: 0, punctured: u64::from(surface == StoreSurface::Objects || surface == StoreSurface::Replica),
                    digest: [3; 32], settled: Some(Timestamp(20)),
                } }).collect(),
                key_posture: [4; 32], databases: vec![database], held: 0, audit: [5; 32],
                kept_totals: Default::default(), family_mask_digest: Some([6; 32]), log_holds: Vec::new(), lost_regions: Vec::new(), erasure_assurance: None, retired: None,
                durable_settlement: Some(DurableSettlement {
                    members: [(database, MemberDischarge::CoveredThrough(position))].into(),
                    key_shredded_positions: [position].into(),
                }),
            },
        };
        (entry, receipt)
    }

    #[test]
    fn retired_receipts_require_the_exact_settled_mask() {
        let issuer = Uuid::from_u128(1);
        let (entry, mut archive) = archived(issuer, 8);
        let subjects = ErasedSubjects { t_e: entry.t_e, version: 8, tables: Default::default(), versions: Default::default() };
        assert_eq!(settled_mask(issuer, 8, &entry, &subjects, &archive), None);
        let digest = erase_ledger::family_mask_digest(issuer, &entry.units, &subjects);
        archive.evidence.family_mask_digest = Some(digest);
        assert_eq!(settled_mask(issuer, 8, &entry, &subjects, &archive), Some(digest));
        assert_eq!(settled_mask(issuer, 9, &entry, &subjects, &archive), None);
        archive.erase_ordinals = [2, 8].into();
        assert_eq!(settled_mask(issuer, 8, &entry, &subjects, &archive), None);
        archive.erase_ordinals = entry.erase_ordinals.clone();
        archive.evidence.surfaces[0].state = SurfaceState::Pending;
        assert_eq!(settled_mask(issuer, 8, &entry, &subjects, &archive), None);
        archive.evidence.surfaces[0].state = SurfaceState::Deleted;
        archive.evidence.durable_settlement.as_mut().unwrap().key_shredded_positions.clear();
        assert_eq!(settled_mask(issuer, 8, &entry, &subjects, &archive), None);
    }

    #[test]
    fn retirement_preserves_the_mask_until_every_router_is_counted() {
        let issuer = Uuid::from_u128(1);
        let (mut entry, mut archive) = archived(issuer, 8);
        let models = rtdb_index::generation::router_models_table();
        entry.tables.push((models.clone(), 1));
        let subjects = ErasedSubjects {
            t_e: entry.t_e, version: 8, versions: Default::default(),
            tables: [(models, [(rtdb_value::id::Iid([2; 16]), 0)].into())].into(),
        };
        let digest = erase_ledger::family_mask_digest(issuer, &entry.units, &subjects);
        archive.evidence.family_mask_digest = Some(digest);
        assert_eq!(settled_mask(issuer, 8, &entry, &subjects, &archive), None);
        archive.evidence.surfaces.push(SurfaceLine {
            surface: StoreSurface::IndexRouters, state: SurfaceState::Deleted, deleted: 2, punctured: 0,
            digest: [3; 32], settled: Some(Timestamp(20)),
        });
        assert_eq!(settled_mask(issuer, 8, &entry, &subjects, &archive), None);
        let line = |id| router_line(archive.erased, archive.evidence.audit, Some(Timestamp(20)), [rtdb_value::id::Iid([id; 16])].into_iter());
        *archive.evidence.surfaces.last_mut().unwrap() = line(3);
        assert_eq!(settled_mask(issuer, 8, &entry, &subjects, &archive), None);
        *archive.evidence.surfaces.last_mut().unwrap() = line(2);
        assert_eq!(settled_mask(issuer, 8, &entry, &subjects, &archive), Some(digest));
    }

    #[test]
    fn retirement_passes_no_entry_that_is_missing_before_the_next_one() {
        let issuer = Uuid::from_u128(1);
        let (mut entry, _) = archived(issuer, 8);
        let windows = Windows { witness: Duration::ZERO, decision: Duration::ZERO, skew: Duration::ZERO };
        let late = Timestamp(entry.t_e.0 + entry.inflight_micros as i64 + 1);
        let retire = |entry: &Entry, position, previous| {
            ordinary_retirement(issuer, position, entry, [6; 32], windows, late, previous).map(|eligible| eligible.record)
        };
        let first = retire(&entry, 8, None).unwrap();
        assert_eq!((first.through, first.entries), (8, 1));
        entry.number = 3;
        assert_eq!(retire(&entry, 12, Some(first)), None, "the second entry is not listed");
        entry.number = 2;
        assert_eq!(retire(&entry, 12, Some(first)).map(|record| record.entries), Some(2));
    }

    #[test]
    fn retirement_requires_each_time_boundary_independently() {
        let (entry, _) = archived(Uuid::from_u128(1), 8);
        let window = Duration::from_micros(entry.inflight_micros);
        let skew = Duration::from_micros(5);
        let fixed_expiry = entry.inflight_micros as i64 + entry.t_e.0;
        let windows = Windows { witness: window, decision: Duration::ZERO, skew };
        assert!(!windows.elapsed(&entry, Timestamp(fixed_expiry)));
        assert!(windows.elapsed(&entry, Timestamp(fixed_expiry + 1)));
        let long_lease = Windows { decision: window, ..windows };
        assert!(!long_lease.elapsed(&entry, Timestamp(fixed_expiry + 4)));
        assert!(long_lease.elapsed(&entry, Timestamp(fixed_expiry + 5)));
        let inflight_only = Windows { witness: Duration::ZERO, ..windows };
        assert!(!inflight_only.elapsed(&entry, Timestamp(fixed_expiry)));
        assert!(inflight_only.elapsed(&entry, Timestamp(fixed_expiry + 1)));
        let witness_only = Windows { witness: window + Duration::from_secs(1), ..windows };
        assert!(!witness_only.elapsed(&entry, Timestamp(fixed_expiry + 1_000_000)));
        assert!(witness_only.elapsed(&entry, Timestamp(fixed_expiry + 1_000_001)));
    }

    #[test]
    fn legacy_retirement_heads_have_no_time_floor_and_unknown_fields_are_refused() {
        let prior = serde_json::json!({
            "retirement": { "through": 5, "floor": 10, "digest": vec![0; 32], "entries": 1 },
            "generations": PurgedGenerations::default(),
        });
        let head: Head = serde_json::from_value(prior.clone()).unwrap();
        assert_eq!(head.retirement.through, 5);
        assert_eq!(head.retired_through, None);
        assert_eq!(head.windows, RetirementWindows::unknown_history());

        for field in ["head", "retirement"] {
            let mut corrupted = prior.clone();
            let target = if field == "head" { &mut corrupted } else { &mut corrupted["retirement"] };
            target["unknown"] = serde_json::json!(true);
            assert!(serde_json::from_value::<Head>(corrupted).is_err());
        }
    }

    #[test]
    fn a_retired_entry_is_distinct_from_an_erase_that_never_existed() {
        crate::run(async {
            let store = rtdb_unit_store::memory::units();
            let issuer = Uuid::from_u128(1);
            let record = Retirement { through: 8, floor: 9, digest: [1; 32], entries: 1 };
            let eligible = EligibleRetirement { issuer, previous: None, record, generations: PurgedGenerations::default(), windows: WINDOWS, keeper_lower: Timestamp(100) };
            assert_eq!(publish(&store, "domain", eligible).await.unwrap(), record);
            assert_eq!(frontier(&store, "domain", issuer).await.unwrap(), Some(record));
            assert_eq!(erase_ledger::written_entry(&store, "domain", issuer, 8).await.unwrap_err().code, crate::errors::ERASE_RETIRED);
            assert!(erase_ledger::written_entry(&store, "domain", issuer, 7).await.unwrap().is_none());
            assert_eq!(require_basis(&store, "domain", issuer, 8).await.unwrap_err().code, crate::errors::ERASE_RETIRED);
            assert!(require_basis(&store, "domain", issuer, 9).await.is_ok());
        })
    }

    #[test]
    fn an_entry_read_racing_publication_refuses_while_the_object_is_still_present() {
        crate::run(async {
            use std::{ops::Range, sync::{Arc, Mutex}};
            use rtdb_blob::{BlobMeta, BlobStore, ListContinuation, ListPage, NamespaceId, ReadContext, StagePayload, UploadToken, error::Result as BlobResult};

            struct RetireDuringRead {
                inner: Arc<dyn BlobStore>,
                store: Arc<UnitStore>,
                target: ObjectKey,
                retirement: Mutex<Option<EligibleRetirement>>,
            }

            #[async_trait::async_trait]
            impl BlobStore for RetireDuringRead {
                fn namespace(&self) -> &NamespaceId { self.inner.namespace() }

                async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> BlobResult<Bytes> {
                    let bytes = self.inner.read(key, range, ctx).await?;
                    if key == &self.target {
                        let retirement = self.retirement.lock().unwrap().take();
                        if let Some(retirement) = retirement {
                            publish(&self.store, "domain", retirement).await.unwrap();
                        }
                    }
                    Ok(bytes)
                }

                async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<BlobMeta> { self.inner.head(key, ctx).await }
                async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<Option<(Bytes, Tag)>> {
                    self.inner.get_tagged(key, ctx).await
                }
                async fn create(&self, _: &ObjectKey, _: Bytes) -> BlobResult<CreateOutcome> { unreachable!() }
                async fn replace(&self, _: &ObjectKey, _: &Tag, _: Bytes) -> BlobResult<ReplaceOutcome> { unreachable!() }
                async fn delete_tagged(&self, _: &ObjectKey, _: &Tag) -> BlobResult<rtdb_blob::DeleteOutcome> { unreachable!() }
                async fn list_page(&self, _: Option<&ObjectKey>, _: Option<&ListContinuation>, _: usize, _: &ReadContext) -> BlobResult<ListPage> {
                    unreachable!()
                }
                async fn stage(&self, _: &ObjectKey, _: StagePayload) -> BlobResult<UploadToken> { unreachable!() }
                async fn complete(&self, _: &UploadToken) -> BlobResult<CreateOutcome> { unreachable!() }
                async fn abort(&self, _: &UploadToken) -> BlobResult<rtdb_blob::AbortOutcome> { unreachable!() }
                async fn completed(&self, _: &UploadToken) -> BlobResult<Option<BlobMeta>> { unreachable!() }
                fn certifies_tagged_absence(&self) -> bool { true }
            }

            let memory = rtdb_unit_store::memory::MemoryUnits::new();
            let store = memory.writer();
            let issuer = Uuid::from_u128(1);
            let (entry, _) = archived(issuer, 8);
            let key = erase_ledger::entry_key("domain", issuer, 8).unwrap();
            let mut bytes = erase_ledger::ENTRY.to_vec();
            ciborium::into_writer(&entry, &mut bytes).unwrap();
            erase_ledger::put_unit(store, key.clone(), Bytes::from(bytes)).await.unwrap();
            assert!(erase_ledger::written_entry(store, "domain", issuer, 8).await.unwrap().is_some());

            let record = Retirement { through: 8, floor: 9, digest: [1; 32], entries: 1 };
            let retirement = EligibleRetirement {
                issuer, previous: None, record, generations: PurgedGenerations::default(),
                windows: WINDOWS, keeper_lower: Timestamp(100),
            };
            let target = ObjectKey::new(rtdb_blob::FamilySpace::Unit.prefix()).unwrap().join(&key).unwrap();
            let reader = memory.reader(|inner| Arc::new(RetireDuringRead {
                inner, store: Arc::clone(store), target, retirement: Mutex::new(Some(retirement)),
            }));
            assert_eq!(frontier(&reader, "domain", issuer).await.unwrap(), None);
            assert_eq!(erase_ledger::written_entry(&reader, "domain", issuer, 8).await.unwrap_err().code, crate::errors::ERASE_RETIRED);
            assert_eq!(frontier(&reader, "domain", issuer).await.unwrap(), Some(record));
            assert!(store.read_object(&key, ObjectRead::Whole).await.is_ok());
            assert_eq!(erase_ledger::written_entry(&reader, "domain", issuer, 8).await.unwrap_err().code, crate::errors::ERASE_RETIRED);
        })
    }

    #[test]
    fn a_retirement_keeps_generation_floors() {
        crate::run(async {
            use rtdb_value::key_id::GenerationUnit;

            let store = rtdb_unit_store::memory::units();
            let issuer = Uuid::from_u128(1);
            let record = Retirement { through: 8, floor: 9, digest: [1; 32], entries: 1 };
            let protection = [6; 32];
            let first = EligibleRetirement {
                issuer, previous: None, record,
                generations: [GenerationUnit { protection, generation: 3 }].into_iter().collect(),
                windows: WINDOWS, keeper_lower: Timestamp(100),
            };
            publish(&store, "domain", first).await.unwrap();
            let next = EligibleRetirement {
                issuer, previous: Some(record), record: Retirement { through: 9, floor: 10, digest: [2; 32], entries: 2 },
                generations: PurgedGenerations::default(),
                windows: WINDOWS, keeper_lower: Timestamp(100),
            };
            publish(&store, "domain", next).await.unwrap();
            assert_eq!(generations(&store, "domain", issuer).await.unwrap().get(&protection), Some(3));
        })
    }

    #[test]
    fn retirement_frontier_keeps_both_policy_extrema_across_publications() {
        crate::run(async {
            let store = rtdb_unit_store::memory::units();
            let issuer = Uuid::from_u128(1);
            let mut previous = None;
            for (through, witness, skew, lower, floor, ceil, retired_through) in [
                (7, 12, 2, 100, 12, 2, 100), (8, 24, 1, 90, 12, 2, 100), (9, 6, 3, 110, 6, 3, 110),
            ] {
                let record = Retirement { through, floor: through + 1, digest: [through as u8; 32], entries: through - 6 };
                publish(&store, "domain", EligibleRetirement {
                    issuer, previous, record, generations: PurgedGenerations::default(),
                    windows: RetirementWindows { w_floor: Duration::from_secs(witness), skew_ceil: Duration::from_secs(skew) },
                    keeper_lower: Timestamp(lower),
                }).await.unwrap();
                assert_eq!(admission_frontier(&store, "domain", issuer).await.unwrap(), Some(RetirementFrontier {
                    record,
                    windows: RetirementWindows { w_floor: Duration::from_secs(floor), skew_ceil: Duration::from_secs(ceil) },
                    retired_through: Some(Timestamp(retired_through)),
                }));
                previous = Some(record);
            }
        })
    }
}

/// Settles physical removal of the entry and every selector page. A retry can finish an interrupted sweep.
pub async fn remove(
    store: &UnitStore, objects: &ObjectRetirement, domain: &str, issuer: Uuid, position: u64,
) -> Result<()> {
    let Some(record) = at(store, domain, issuer, position).await? else { return Err(invalid()) };
    let entry = erase_ledger::entry_key(domain, issuer, record.through)?;
    close_retired_unit(store, domain, issuer, record.through, &entry).await?;
    for object in store.list(Some(&erase_ledger::page_prefix(domain, issuer, record.through)?)).await? {
        close_retired_unit(store, domain, issuer, record.through, &object.key).await?;
        objects.retire(store, &object.key).await?;
    }
    objects.retire(store, &entry).await?;
    Ok(())
}

/// Closes the name of one stored unit of the erase at `position`. The record is read again after the probe, because the
/// deletion rests on it and on nothing else.
async fn close_retired_unit(store: &UnitStore, domain: &str, issuer: Uuid, position: u64, key: &ObjectKey) -> Result<()> {
    use rtdb_unit_store::retirement::{OBJECT_HELD, RetirementProbe};
    let probe = RetirementProbe::begin(store, key).await?;
    let retired = Dated::read(at(store, domain, issuer, position)).await?.map(|record| record.is_some());
    let unneeded = decide_retired_erase(issuer, key, &retired).ok_or_else(invalid)?;
    if !probe.close_after(store, unneeded).await? {
        return Err(Anomaly::from_code(OBJECT_HELD, format!("Erase ledger unit {key} still has a pending write")));
    }
    Ok(())
}
