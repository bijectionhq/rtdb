//! First-open Xact cutover decision over authenticated retained sections and Home debt.

use crate::HeadPlacement as _;
use crate::write::placement::PlacementFold;
use std::{collections::{BTreeMap, BTreeSet}, future::Future};

use logkeeper_contract::Lsn;
use crate::shard_placement::ShardPlacement;
use rtdb_shard_proof::{XactCutoverScan, scan_xact_cutover};
use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{PlacedRecord as Record, LastGrant, ShardRecord};
use rtdb_history::{Entry as HistoryEntry, frame_header::{FrameCoordinates, FrameHeader, FrameStream}};
use rtdb_log::{DatabaseLog, segment_log::{SegmentLog, commitment::StoredFrame, unframe}};
use rtdb_shard_proof::PlacedFrameHeader;
use rtdb_tx::log_entry::{continuing_entry, copied_parts, created_header_matches, invalid_genesis, mixed_entry};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, schema::{Framed, Schema}};
use uuid::Uuid;

pub(crate) mod floor;

/// A sealed open uses the same read-only path as a live reader.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpenMode {
    ReadOnly,
    Writable,
}

pub(crate) enum OpenAdmission {
    Proceed,
    /// The writable opener must reserve and append the checked marker.
    PublishMarker,
}

/// R87 X.24. The marker caches a complete scan of the selected Home prefix and owner roster.
/// The read-only opener never needs to publish a marker to use an admitted prefix.
pub(crate) async fn admit_open<Scan>(
    placement: &ShardPlacement, mode: OpenMode, scan: impl FnOnce() -> Scan,
) -> Result<OpenAdmission>
where
    Scan: Future<Output = Result<()>>,
{
    if !placement.registers_units() || placement.xact_cutover().is_some() {
        return Ok(OpenAdmission::Proceed);
    }
    scan().await?;
    match mode {
        OpenMode::ReadOnly => Ok(OpenAdmission::Proceed),
        OpenMode::Writable => Ok(OpenAdmission::PublishMarker),
    }
}

/// An outstanding Mark or ledger entry, bound to its coordinator by Home's recovery.
pub(crate) type Debt = (ShardId, Version);

pub(in crate::multi) fn in_flight(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED, message)
        .with_context("reason", "xact-in-flight-at-cutover".into())
}

/// Check every retained shard-operation section, including the giver's retained database for a merged coordinator.
/// The opener must supply authenticated sections and the union of Home's Mark and ledger debt.
pub(crate) fn check_retained<'a>(
    sections: impl IntoIterator<Item = Result<(FrameStream, &'a Framed)>>,
    mut debt: BTreeSet<Debt>,
) -> Result<()> {
    for entry in sections {
        let (stream, section) = entry?;
        check_opened(stream, scan_xact_cutover(section)?, &mut debt)?;
    }
    finish(debt)
}

pub(crate) enum OwnerPrefix {
    Retained { log: SegmentLog, end: Lsn },
    /// The owner's storage port certified that disposal settled and no copy remains.
    Disposed,
}

/// The placement is Home's roster as of the selected prefix.
/// A Prepare that never installed a Place cannot hold any participant or coordinator frames.
fn scan_roster(
    home: Uuid, placement: &ShardPlacement, mut owners: BTreeMap<Uuid, OwnerPrefix>,
) -> Result<Vec<(SegmentLog, Lsn)>> {
    let (current, retired) = owner_databases(placement);
    let mut installed = Vec::new();
    for &database in current.union(&retired) {
        if database == home {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                "The Xact cutover owner roster aliases Home's physical database"));
        }
        match owners.remove(&database) {
            Some(OwnerPrefix::Retained { log, end }) if log.database == database =>
                installed.push((log, end)),
            Some(OwnerPrefix::Disposed) if !current.contains(&database) => {}
            _ => return Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE,
                "An owner in the Xact cutover roster lacks its retained prefix or settled disposal")),
        }
    }
    Ok(installed)
}

fn owner_databases(placement: &ShardPlacement) -> (BTreeSet<Uuid>, BTreeSet<Uuid>) {
    let current = placement.independent_streams().map(|(_, owner)| owner.database()).collect();
    let retired = placement.retired().map(|(_, database)| database)
        .chain(placement.merged_streams().map(|(database, _)| database)).collect();
    (current, retired)
}

/// Classifies an already authenticated copied tail frame for the first-open Xact cutover.
fn scan_copied_xact_cutover(bytes: &[u8]) -> Result<XactCutoverScan> {
    let (version, body) = copied_parts(bytes)?;
    let entry = continuing_entry(body)?;
    let classified = classify_cutover_entry(&entry)?;
    check_kindless_decision_slot(&classified, version)?;
    Ok(classified)
}

/// A scan-only frame paired with the coordinates of its authenticated header.
struct CutoverFrame {
    stream: FrameStream,
    version: Version,
    operation: XactCutoverScan,
}

/// Classifies an authenticated retained frame before strict Xact replay.
/// The caller reads `bytes` from the sealed prefix of the physical database under inspection.
fn scan_retained_xact_cutover(
    database: uuid::Uuid, at: Lsn, bytes: &[u8],
) -> Result<CutoverFrame> {
    let framed = unframe(bytes)?;
    let header = StoredFrame::opening(bytes)?.header;
    if !created_header_matches(database, at, framed.epoch, &header)? {
        return Err(invalid_genesis());
    }
    classify_cutover_body(&framed.record, &header, at)
}

fn classify_cutover_body(bytes: &[u8], header: &FrameHeader, at: Lsn) -> Result<CutoverFrame> {
    let coordinates = scan_coordinates(header)?;
    let stream = coordinates.stream;
    let version = coordinates.version(at)?;
    if header.birth().is_some() {
        crate::write::agreement::strict_body(bytes, header, at)?;
        return Ok(CutoverFrame { stream, version, operation: XactCutoverScan::Ready });
    }
    let entry = continuing_entry(bytes)?;
    let classified = classify_cutover_entry(&entry)?;
    if let XactCutoverScan::KindAbsent { coordinator, .. } = &classified {
        if stream == FrameStream::Control || stream.ordinal() != coordinator.0 {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "A retained Xact requires its coordinator's data stream"));
        }
        check_kindless_decision_slot(&classified, version)?;
    } else {
        crate::write::agreement::strict_body(bytes, header, at)?;
    }
    Ok(CutoverFrame { stream, version, operation: classified })
}

fn check_kindless_decision_slot(classified: &XactCutoverScan, version: rtdb_value::coord::Version) -> Result<()> {
    if let XactCutoverScan::KindAbsent { v, .. } = classified
        && v.checked_add(1) != Some(version.0)
    {
        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "A retained Xact requires its reserved decision version"));
    }
    Ok(())
}

fn classify_cutover_entry(entry: &HistoryEntry) -> Result<XactCutoverScan> {
    let Some(section) = entry.section(rtdb_format::log_record::Record::NAME) else {
        return Ok(XactCutoverScan::Ready);
    };
    let classified = scan_xact_cutover(section)?;
    if entry.sections().len() != 1 {
        return Err(mixed_entry());
    }
    Ok(classified)
}

fn scan_coordinates(header: &FrameHeader) -> Result<FrameCoordinates> {
    match header.extension_bytes() {
        Some(bytes) => Ok(PlacedFrameHeader::decode(bytes)?.coordinates),
        None => header.coordinates(),
    }
}

impl crate::multi::own::own_db::LogShardDatabases {
    /// Selects every physical stream the authenticated Home projection says might hold an Xact.
    async fn open_cutover_roster(&self, placement: &ShardPlacement) -> Result<BTreeMap<Uuid, OwnerPrefix>> {
        let (current, retired) = owner_databases(placement);
        let mut owners = BTreeMap::new();
        for &database in current.union(&retired) {
            let log = self.log_of(database).await?;
            if !current.contains(&database) && self.disposal_settled(&log, database).await? {
                owners.insert(database, OwnerPrefix::Disposed);
                continue;
            }
            let end = self.owner_cutover_end(&log).await?;
            let log = if end == Lsn(0) { SegmentLog::new(database) } else { self.cutover_prefix(log, end).await? };
            owners.insert(database, OwnerPrefix::Retained { log, end });
        }
        Ok(owners)
    }

    /// A passive first-open scan over a selected Home prefix and its installed roster.
    /// Called by the hard cutover together with the strict decoder and checked-marker writer.
    pub(crate) async fn scan_cutover_open(
        &self, home: (&SegmentLog, Lsn), checkpoint: (&ShardPlacement, Lsn),
        masking_mark: Option<Version>, debt: BTreeSet<Debt>, mode: OpenMode,
    ) -> Result<OpenAdmission> {
        check_installed_logs(home, checkpoint, masking_mark, debt, mode,
            async |placement| self.open_cutover_roster(placement).await).await
    }
}

/// Checks the selected physical prefix before first-open replay.
pub(crate) async fn scan_first_open(
    core: &rtdb_writer::WriterCore, log: &DatabaseLog, home: Option<&SegmentLog>,
    checkpoint: &rtdb_tx::replay::Committed, end: Lsn,
) -> Result<()> {
    use crate::multi::own::own_db::LogShardDatabases;
    use rtdb_log::segment_log::{FindTxError, ScanError, log_regressed, next, segment_log_error};
    use rtdb_tx::log_entry::RecordLog as _;

    let catalog_admitted = checkpoint.transactions.head().meta.placed();
    let placement = checkpoint.transactions.head().meta.shard_placement();
    let checkpoint = checkpoint.head;
    if placement.xact_cutover().is_some() || (!placement.registers_units() && end == checkpoint) {
        return Ok(());
    }
    let databases = LogShardDatabases::over_reader(core, log.clone())?;
    let home = match home {
        Some(home) => home.clone().with_record_protection(core.stream_protection(&crate::write::agreement::PlacedAgreement)),
        None if end == Lsn(0) => SegmentLog::new(log.database()),
        None => databases.cutover_prefix(log.clone(), end).await?,
    };
    if !catalog_admitted {
        use rtdb_history::admission::SchemaAdmitted;
        use rtdb_writer::record_protection::AlignedAgreement;

        let aligned = home.clone().with_record_protection(core.stream_protection(&AlignedAgreement));
        let schemas = core.catalogs().schemas()?;
        let admitted = aligned.find_tx(next(checkpoint)?..=end, |at, bytes| {
            let entry = aligned.decode(at, bytes)?;
            let Some(admission) = entry.sections.decode_section::<SchemaAdmitted>()? else { return Ok(false); };
            schemas.require_reads(&admission)?;
            Ok(rtdb_fold_persisted::catalog::placed(admission.schemas()))
        }).await.map_err(|error| match error {
            FindTxError::Predicate(error) => error,
            FindTxError::Scan(ScanError::Read(error)) => segment_log_error(error),
            FindTxError::Scan(ScanError::Regressed) => log_regressed("The cutover prefix moved backwards"),
            FindTxError::Scan(ScanError::Trimmed { .. } | ScanError::Gap) =>
                in_flight("The retained suffix cannot establish the selected Home prefix"),
        })?;
        if admitted.is_none() {
            return Ok(());
        }
    }
    let masking_mark = match &core.options().masking_marks {
        Some(marks) => marks.read(log.database()).await?.erase.map(Version),
        None => None,
    };
    databases.scan_cutover_open((&home, end), (placement, checkpoint), masking_mark, BTreeSet::new(), OpenMode::ReadOnly).await?;
    Ok(())
}

/// Reconstruct only the placement roster and checked marker from Home's installed suffix.
fn project_roster<'a>(
    (checkpoint, through): (&ShardPlacement, Lsn),
    frames: impl Iterator<Item = (Lsn, &'a CutoverFrame)>,
) -> Result<ShardPlacement> {
    let mut placement = checkpoint.clone();
    for (at, frame) in frames {
        if at <= through || frame.stream != FrameStream::Home {
            continue;
        }
        if let XactCutoverScan::Placement(record) = &frame.operation {
            placement = placement.fold_record(record, frame.version.0)?;
        }
    }
    Ok(placement)
}

/// Check the still-retained prefix of each selected physical database, through its installed end.
/// Read-only callers select committed prefixes.
/// The writable opener must also fence the old writers before it can persist CutoverChecked.
/// Its ledger debt is independent of the owed entries recovered here from Home's actual Marks.
async fn check_installed_logs(
    home: (&SegmentLog, Lsn),
    (checkpoint, checkpoint_through): (&ShardPlacement, Lsn),
    masking_mark: Option<Version>,
    mut debt: BTreeSet<Debt>,
    mode: OpenMode,
    open_owners: impl AsyncFnOnce(&ShardPlacement) -> Result<BTreeMap<Uuid, OwnerPrefix>>,
) -> Result<OpenAdmission> {
    if checkpoint.xact_cutover().is_some() {
        return Ok(OpenAdmission::Proceed);
    }
    let (log, installed_end) = home;
    let (retained_from, retained_home) = log.read_retained(installed_end, |at, bytes| {
        scan_retained_xact_cutover(log.database, at, bytes)
    }).await?;
    if retained_from.0 > checkpoint_through.0.saturating_add(1) {
        return Err(in_flight("A legacy Home checkpoint lacks the retained suffix that can prove its scoped debt"));
    }
    let checkpoint_at = (checkpoint, checkpoint_through);
    let placement = project_roster(checkpoint_at, retained_home.iter().map(|frame| (frame.at, &frame.entry)))?;
    admit_open(&placement, mode, || async {
        let marks = retained_home.iter().filter_map(|frame| match (frame.entry.stream, &frame.entry.operation) {
            (FrameStream::Home | FrameStream::Control, XactCutoverScan::Mark { through, last_grant }) => {
                Some((*through, last_grant))
            }
            _ => None,
        });
        let mark_debt = retained_mark_debt(checkpoint.mark_w(), marks);
        debt.extend(retained_scoped_debt(checkpoint_at, masking_mark, retained_home.iter()
            .map(|frame| (frame.at, frame.entry.stream, &frame.entry.operation)))?);
        if let Ok(owed) = &mark_debt {
            debt.extend(owed.iter().copied());
        }
        for frame in retained_home {
            let CutoverFrame { stream, operation, .. } = frame.entry;
            check_opened(stream, operation, &mut debt)?;
        }
        let owners = open_owners(&placement).await?;
        let installed = scan_roster(log.database, &placement, owners)?;
        for (log, installed_end) in installed {
            let (_, retained) = log.read_retained(installed_end, |at, bytes| {
                scan_retained_xact_cutover(log.database, at, bytes)
            }).await?;
            for frame in retained {
                let CutoverFrame { stream, operation, .. } = frame.entry;
                check_opened(stream, operation, &mut debt)?;
            }
        }
        mark_debt?;
        finish(debt)
    }).await
}

/// X.20 includes the independent scoped ledger debt.
/// A retained grant covered by the checkpoint must not resurrect a debt that the checkpoint has settled.
fn retained_scoped_debt<'a>(
    (checkpoint, through): (&ShardPlacement, Lsn), masking_mark: Option<Version>,
    frames: impl Iterator<Item = (Lsn, FrameStream, &'a XactCutoverScan)>,
) -> Result<BTreeSet<Debt>> {
    let mut scoped: BTreeSet<_> = checkpoint.unit_scopes().grants().iter()
        .map(|(&v, grant)| (ShardId(grant.coordinator), Version(v)))
        .collect();
    for (at, stream, operation) in frames {
        let XactCutoverScan::ScopedGrant { coordinator, v, marked } = operation else { continue };
        if !matches!(stream, FrameStream::Home | FrameStream::Control) {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                "A retained ScopedGrant is outside Home"));
        }
        if at <= through {
            continue;
        }
        scoped.retain(|&(_, v)| v.0 > *marked);
        if v > marked {
            scoped.insert((*coordinator, Version(*v)));
        }
    }
    scoped.retain(|&(_, v)| masking_mark.is_none_or(|mark| v > mark));
    Ok(scoped)
}

/// A legacy checkpoint projects both ordinary and owed grants onto the same owner vector.
/// A retained full Home Mark and its suffix replace that projection with the actual owed entries.
fn retained_mark_debt<'a>(
    checkpoint_through: Option<u64>,
    marks: impl Iterator<Item = (u64, &'a LastGrant)>,
) -> Result<BTreeSet<Debt>> {
    let mut through = None;
    let mut saw_full = false;
    let mut debt = BTreeSet::new();
    for (w, last_grant) in marks {
        through = Some(through.map_or(w, |prior: u64| prior.max(w)));
        if last_grant.is_full() {
            saw_full = true;
            debt.clear();
        }
        debt.extend(last_grant.grants().iter().filter_map(|grant| {
            grant.owed.map(|coordinator| (coordinator, Version(grant.version)))
        }));
    }
    if checkpoint_through.is_some_and(|checkpoint| !saw_full || through < Some(checkpoint)) {
        return Err(in_flight("A legacy Home checkpoint lacks retained Marks that can prove its Xact debt"));
    }
    Ok(debt)
}

fn finish(debt: BTreeSet<Debt>) -> Result<()> {
    if !debt.is_empty() {
        return Err(in_flight("Home owes an Xact whose coordinator decision is no longer retained"));
    }
    Ok(())
}

fn check_opened(stream: FrameStream, operation: XactCutoverScan, debt: &mut BTreeSet<Debt>) -> Result<()> {
    let owner = (stream != FrameStream::Control).then(|| ShardId(stream.ordinal()));
    let mut copied = Vec::new();
    check_operation(owner, operation, debt, &mut copied)?;
    while let Some((giver, body)) = copied.pop() {
        let operation = scan_copied_xact_cutover(&body)?;
        check_operation(Some(giver), operation, debt, &mut copied)?;
    }
    Ok(())
}

fn check_operation(
    owner: Option<ShardId>, operation: XactCutoverScan, debt: &mut BTreeSet<Debt>,
    copied: &mut Vec<(ShardId, Vec<u8>)>,
) -> Result<()> {
    match operation {
        XactCutoverScan::KindAbsent { coordinator, .. } | XactCutoverScan::Decision { coordinator, .. }
            if owner != Some(coordinator) =>
        {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                "A retained Xact is outside its coordinator data stream"));
        }
        XactCutoverScan::KindAbsent { .. } => return Err(in_flight("A retained Xact predates the required participant kind")),
        XactCutoverScan::Decision { coordinator, v } => {
            debt.remove(&(coordinator, Version(v)));
        }
        XactCutoverScan::Adopted { from, copied: frames } => {
            if owner.is_none() {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "A retained adopted tail is outside a data stream"));
            }
            copied.extend(frames.into_iter().rev().map(|body| (from, body)));
        }
        XactCutoverScan::Ready | XactCutoverScan::Placement(_) | XactCutoverScan::Mark { .. }
        | XactCutoverScan::ScopedGrant { .. } => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::write::placement::{grant_bounds, grant_listing};

    use super::*;
    use rtdb_shard_proof::record::{AdoptedTail, MarkGrant};

    #[test]
    fn cutover_classifies_kindless_retained_data_without_decoding_it_for_replay() {
        use rtdb_shard_proof::PlacedTime;

        let mut legacy = vec![0xa2, 0x03, 40, 0x08, 10, 0x12, 32];
        legacy.extend([4; 32]);
        legacy.extend([0x18, 1, 0x22, 0]);
        let section = rtdb_value::schema::Framed::from_parts(
            rtdb_format::log_record::Record::NAME.into(), rtdb_format::log_record::Record::ID, legacy,
        );
        let bytes = HistoryEntry::new(vec![section]).unwrap().encode().unwrap();
        let header = |stream| FrameHeader::decode(&PlacedFrameHeader {
            segment: logkeeper_contract::SegmentId(0),
            time: PlacedTime::Untimed, coordinates: FrameCoordinates { stream, ..FrameCoordinates::default() },
            digest: [0; 32], placed: true, commitment: None,
        }.encode().unwrap()).unwrap();
        let owner = FrameStream::Shard { shard: 1_u32.try_into().unwrap(), epoch: 5, home_epoch: 3 };
        let kindless = XactCutoverScan::KindAbsent { coordinator: rtdb_format::log_record::shard::ShardId::HOME, v: 10 };
        assert_eq!(classify_cutover_body(&bytes, &header(FrameStream::Home), Lsn(11)).unwrap().operation, kindless);
        for (stream, at) in [(FrameStream::Control, Lsn(11)), (owner, Lsn(11)), (FrameStream::Home, Lsn(12))] {
            assert!(matches!(classify_cutover_body(&bytes, &header(stream), at),
                Err(error) if error.code == rtdb_log::errors::LOG_CORRUPTED));
        }
        let copied = |version: u64| [version.to_be_bytes().as_slice(), &bytes].concat();
        assert_eq!(scan_copied_xact_cutover(&copied(11)).unwrap(), kindless);
        assert_eq!(scan_copied_xact_cutover(&copied(12)).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
    }
    use rtdb_value::schema::{Schema, SchemaId};

    const V: Version = Version(10);

    fn home_commit(share: &[u8]) -> Framed {
        // ShardRecord tag 52, version 10, a 32-byte digest, Commit and one Home share.
        let mut bytes = vec![0xa2, 0x03, 40 + share.len() as u8, 0x08, V.0 as u8, 0x12, 32];
        bytes.extend([4; 32]);
        bytes.extend([0x18, 1, 0x22, share.len() as u8]);
        bytes.extend_from_slice(share);
        Framed::from_parts(rtdb_format::log_record::Record::NAME.into(), rtdb_format::log_record::Record::ID, bytes)
    }

    fn adopted(from: ShardId, source: Framed) -> Framed {
        let entry = rtdb_history::Entry::new(vec![source]).unwrap();
        let mut body = 11u64.to_be_bytes().to_vec();
        body.extend(entry.encode().unwrap());
        Framed::encode(&rtdb_shard_proof::PlacedRecordFacts.encode(&ShardRecord::Adopted {
            place: 12, from, root: None, giver_edep: None, tail: AdoptedTail::Copied(vec![body]),
        }).unwrap()).unwrap().into_untyped()
    }

    fn prepared() -> ShardPlacement {
        ShardPlacement::default().fold_record(&ShardRecord::Prepare {
            shard: ShardId(1), database: uuid::Uuid::from_bytes([7; 16]), capacity: 16,
        }, 3).unwrap()
    }

    #[tokio::test]
    async fn cutover_read_scan_rejects_kindless_only_inside_the_selected_prefix() -> Result<()> {
        use rtdb_shard_proof::record::PlacedRecord as Record;
        use rtdb_history::frame_header::{ContinuingTime, FrameCoordinates, HeaderInput};
        use rtdb_value::timestamp::Timestamp;

        use crate::{HomeLog, LoggedFrame, SegmentHomeLog, test_support::{Cell, DATABASE}};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let writer = cell.writer(DATABASE, 1).await;
        let rtdb_writer::Role::Writer(epoch) = writer.role() else { panic!("The fixture needs an awake writer") };
        let prefix = writer.state().head;
        let log = writer.segment_log();
        let home = SegmentHomeLog::new(log.clone(), cell.units(), epoch, prefix)?;
        home.append(vec![LoggedFrame::record(FrameCoordinates::default(), Record::Shard(ShardRecord::Prepare {
            shard: ShardId(1), database: Uuid::from_u128(17), capacity: 16,
        }))]).await?;
        let selected = log.head().await.map_err(rtdb_log::segment_log::segment_log_error)?;
        let clean = cell.logs.reader(DATABASE).await?;
        assert_eq!(clean.state().head, selected);
        assert!(clean.state().transactions.head().meta.shard_placement().xact_cutover().is_none());
        assert_eq!(cell.committed(DATABASE).await, selected);
        drop(clean);

        let at = home.next();
        let coordinates = FrameCoordinates::aligned_at(at, Version(V.0 + 1))?;
        let body = rtdb_history::Entry::new(vec![home_commit(&[])])?.encode()?;
        let plain = log.prepare_plain(at, epoch, &body, false)?;
        let segment = log.seat().ok_or_else(rtdb_log::no_writer)?.segment().id;
        let encode = |digest| FrameHeader::decode(&PlacedFrameHeader {
            segment, digest, coordinates, time: rtdb_shard_proof::PlacedTime::Committed(Timestamp(200)), commitment: None, placed: true,
        }.encode()?);
        let frame = log.seal_prepared(at, coordinates.address(at)?, plain, false,
            rtdb_log::segment_log::commitment::SealHeader::Continuing(&encode)).await?;
        log.append(vec![(at, frame.record)]).await.map_err(rtdb_log::segment_log::segment_log_error)?;

        let physical = cell.logs.observer(DATABASE);
        scan_first_open(&writer, &physical, Some(log), writer.state(), selected).await?;
        let refusal = scan_first_open(&writer, &physical, Some(log), writer.state(), at).await.unwrap_err();
        assert_eq!(refusal.code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);
        assert_eq!(refusal.context.get("reason"), Some(&"xact-in-flight-at-cutover".into()));
        let read = cell.logs.reader(DATABASE).await.err().expect("a placed read open scans before replay");
        assert_eq!(read.code, refusal.code);
        assert_eq!(read.context.get("reason"), refusal.context.get("reason"));
        assert_eq!(cell.committed(DATABASE).await, at);
        Ok(())
    }

    #[tokio::test]
    async fn cutover_open_selects_the_roster_and_skips_it_for_a_checked_checkpoint() {
        let home = SegmentLog::new(Uuid::from_u128(1));
        let prepared = prepared();
        let checked = prepared.fold_record(&ShardRecord::CutoverChecked {
            time: rtdb_value::timestamp::Timestamp(22),
        }, 4).unwrap();
        let tracked = std::cell::Cell::new(false);
        let reader = check_installed_logs(
            (&home, Lsn(0)), (&prepared, Lsn(3)), None, BTreeSet::new(), OpenMode::ReadOnly,
            async |placement| {
                assert!(placement.registers_units());
                assert!(placement.independent_streams().next().is_none());
                tracked.set(true);
                Ok(BTreeMap::new())
            },
        ).await.unwrap();
        assert!(tracked.get());
        assert!(matches!(reader, OpenAdmission::Proceed));
        let already_checked = check_installed_logs(
            (&home, Lsn(4)), (&checked, Lsn(4)), None, BTreeSet::new(), OpenMode::Writable,
            async |_| panic!("a checked checkpoint opens without scanning either prefix"),
        ).await.unwrap();
        assert!(matches!(already_checked, OpenAdmission::Proceed));
    }

    #[test]
    fn cutover_roster_requires_active_and_merged_owner_databases() {
        use rtdb_format::log_record::shard::PlaceRange;

        let [home, active, merged, unused] = [1, 2, 3, 4].map(uuid::Uuid::from_u128);
        let place = |start, end| vec![PlaceRange::Prefixes { start: u32::to_be_bytes(start), end: Some(u32::to_be_bytes(end)) }];
        let placement = ShardPlacement::default()
            .fold_record(&ShardRecord::Prepare { shard: ShardId(1), database: active, capacity: 16 }, 2).unwrap()
            .fold_record(&ShardRecord::Place { places: place(1, 2), shard: ShardId(1), epoch: 1, seat: None }, 3).unwrap()
            .fold_record(&ShardRecord::Prepare { shard: ShardId(2), database: merged, capacity: 16 }, 4).unwrap()
            .fold_record(&ShardRecord::Stream { shard: ShardId(2), database: merged }, 5).unwrap()
            .fold_record(&ShardRecord::Place { places: place(2, 3), shard: ShardId(2), epoch: 1, seat: None }, 6).unwrap()
            .fold_record(&ShardRecord::Place { places: place(2, 3), shard: ShardId::HOME, epoch: 0, seat: None }, 7).unwrap()
            .fold_record(&ShardRecord::Stream { shard: ShardId(2), database: Uuid::nil() }, 8).unwrap()
            .fold_record(&ShardRecord::Prepare { shard: ShardId(3), database: unused, capacity: 16 }, 9).unwrap();

        let active_log = SegmentLog::new(active);
        let merged_log = SegmentLog::new(merged);
        let prefix = |log: &SegmentLog| OwnerPrefix::Retained { log: log.clone(), end: Lsn(4) };
        let approved = scan_roster(home, &placement, BTreeMap::from([
            (active, prefix(&active_log)), (merged, prefix(&merged_log)),
        ])).unwrap();
        assert_eq!(approved.into_iter().map(|(log, end)| (log.database, end)).collect::<Vec<_>>(),
            [(active, Lsn(4)), (merged, Lsn(4))]);
        let collected = scan_roster(home, &placement, BTreeMap::from([
            (active, prefix(&active_log)), (merged, OwnerPrefix::Disposed),
        ])).unwrap();
        assert_eq!(collected.len(), 1);
        for owners in [
            BTreeMap::from([(active, prefix(&active_log))]),
            BTreeMap::from([(active, prefix(&merged_log)), (merged, OwnerPrefix::Disposed)]),
            BTreeMap::from([(active, OwnerPrefix::Disposed), (merged, OwnerPrefix::Disposed)]),
        ] {
            let refused = scan_roster(home, &placement, owners).err().unwrap();
            assert_eq!(refused.code, rtdb_log::errors::LOG_UNAVAILABLE);
        }
    }

    #[test]
    fn cutover_projects_new_owners_from_only_the_installed_home_suffix() {
        use rtdb_format::log_record::shard::PlaceRange;

        let from = Lsn(4);
        let owner = ShardId(2);
        let current = Uuid::from_u128(2);
        let foreign = Uuid::from_u128(3);
        let decode_shard = |version: u64, stream, record: ShardRecord| {
            let frame = Framed::encode(&rtdb_shard_proof::PlacedRecordFacts.encode(&record).unwrap()).unwrap().into_untyped();
            let operation = scan_xact_cutover(&frame).unwrap();
            CutoverFrame { stream, version: Version(version), operation }
        };
        let prepare = |version, stream, database| decode_shard(version, stream, ShardRecord::Prepare { shard: owner, database, capacity: 16 });
        let place = decode_shard(15, FrameStream::Home, ShardRecord::Place {
            places: vec![PlaceRange::of_cells(1, 5)], shard: owner, epoch: 1, seat: None,
        });
        let legacy = CutoverFrame {
            stream: FrameStream::Home,
            version: Version(12),
            operation: scan_xact_cutover(&home_commit(&[])).unwrap(),
        };
        let frames = [
            (from, prepare(3, FrameStream::Home, foreign)),
            (Lsn(5), prepare(10, FrameStream::Home, current)),
            (Lsn(6), legacy),
            (Lsn(7), prepare(14, FrameStream::Control, foreign)),
            (Lsn(8), place),
        ];
        let checkpoint = ShardPlacement::default();
        let placement = project_roster((&checkpoint, from), frames.iter().map(|(at, frame)| (*at, frame))).unwrap();
        assert_eq!(placement.version(), 15);
        assert_eq!(placement.independent_streams().map(|(shard, owner)| (shard, owner.database())).collect::<Vec<_>>(),
            vec![(owner, current)]);
        let (_, legacy) = &frames[2];
        assert_eq!(legacy.operation, XactCutoverScan::KindAbsent { coordinator: ShardId::HOME, v: V.0 });
        assert!(check_opened(legacy.stream, legacy.operation.clone(), &mut BTreeSet::new()).is_err());
    }

    #[tokio::test]
    async fn cutover_open_scans_an_unmarked_placed_reader_and_admits_it_without_a_marker() {
        let placement = prepared();
        let scanned = std::cell::Cell::new(false);
        let admitted = admit_open(&placement, OpenMode::ReadOnly, || async {
            scanned.set(true);
            check_retained([], BTreeSet::new())
        }).await.unwrap();
        assert!(scanned.get());
        assert!(matches!(admitted, OpenAdmission::Proceed));
        assert_eq!(placement.xact_cutover(), None);
    }

    #[tokio::test]
    async fn cutover_open_proposes_a_marker_only_for_a_writable_open_after_a_clean_scan() {
        let placement = prepared();
        let admitted = admit_open(&placement, OpenMode::Writable, || async {
            check_retained([], BTreeSet::new())
        }).await.unwrap();
        assert!(matches!(admitted, OpenAdmission::PublishMarker));
        assert_eq!(placement.xact_cutover(), None);
        let time = rtdb_value::timestamp::Timestamp(29);
        let checked = placement.fold_record(&ShardRecord::CutoverChecked { time }, 4).unwrap();
        assert_eq!(checked.xact_cutover(), Some((Version(4), time)));
        for mode in [OpenMode::ReadOnly, OpenMode::Writable] {
            for bypass in [&checked, &ShardPlacement::default()] {
                let admitted = admit_open(bypass, mode, || async {
                    panic!("An already marked or never-placed open does not scan")
                }).await.unwrap();
                assert!(matches!(admitted, OpenAdmission::Proceed));
            }
        }
    }

    #[tokio::test]
    async fn cutover_open_refuses_a_dirty_prefix_in_both_modes() {
        let placement = prepared();
        let legacy = home_commit(&[]);
        for mode in [OpenMode::ReadOnly, OpenMode::Writable] {
            let refused = admit_open(&placement, mode, || async {
                check_retained([Ok((FrameStream::Home, &legacy))], BTreeSet::new())
            }).await.err().unwrap();
            assert_eq!(refused.code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);
            assert_eq!(refused.context.get("reason"), Some(&"xact-in-flight-at-cutover".into()));
        }
    }

    #[test]
    fn cutover_refuses_orphan_mark_or_ledger_debt_without_classifying_its_outcome() {
        let refused = check_retained([], BTreeSet::from([(ShardId::HOME, V)])).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);
        assert_eq!(refused.context.get("reason"), Some(&"xact-in-flight-at-cutover".into()));
        assert!(check_retained([], BTreeSet::new()).is_ok());
    }

    #[test]
    fn cutover_refuses_a_retained_kindless_xact_even_without_any_debt() {
        let section = home_commit(&[]);
        let refused = check_retained([Ok((FrameStream::Home, &section))], BTreeSet::new()).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);
        assert_eq!(refused.context.get("reason"), Some(&"xact-in-flight-at-cutover".into()));
    }

    #[test]
    fn cutover_matches_debt_to_a_retained_decision_on_its_coordinator_data_stream() {
        let section = home_commit(&[0x22, 2, 0x0a, 0]);
        let debt = BTreeSet::from([(ShardId::HOME, V)]);
        assert!(check_retained([Ok((FrameStream::Home, &section))], debt.clone()).is_ok());

        let different_coordinator = BTreeSet::from([(ShardId(1), V)]);
        let refused = check_retained([Ok((FrameStream::Home, &section))], different_coordinator).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);

        let refused = check_retained([Ok((FrameStream::Control, &section))], debt).unwrap_err();
        assert_eq!(refused.code, rtdb_log::errors::LOG_CORRUPTED);
    }

    #[test]
    fn cutover_propagates_schema_and_read_failures_even_when_home_owes_debt() {
        let debt = BTreeSet::from([(ShardId::HOME, V)]);
        let unknown = Framed::from_parts(rtdb_format::log_record::Record::NAME.into(), SchemaId([0; 32]), vec![]);
        let refused = check_retained([Ok((FrameStream::Home, &unknown))], debt.clone()).unwrap_err();
        assert_eq!(refused.code, rtdb_value::errors::BEHIND_SCHEMA);

        let read = Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE, "The retained read failed"));
        let refused = check_retained([read], debt).unwrap_err();
        assert_eq!(refused.code, rtdb_log::errors::LOG_UNAVAILABLE);
    }

    #[test]
    fn cutover_refuses_a_kindless_decision_in_a_nested_adopted_tail() {
        let tail = adopted(ShardId(1), adopted(ShardId::HOME, home_commit(&[])));
        let refused = check_retained([Ok((FrameStream::Home, &tail))], BTreeSet::new()).unwrap_err();
        assert_eq!(refused.context.get("reason"), Some(&"xact-in-flight-at-cutover".into()));
    }

    #[test]
    fn cutover_preserves_a_kindless_decisions_wrong_giver_error() {
        let wrong_giver = adopted(ShardId(1), home_commit(&[]));
        let refused = check_retained([Ok((FrameStream::Home, &wrong_giver))], BTreeSet::new()).unwrap_err();
        assert_eq!(refused.code, rtdb_log::errors::LOG_CORRUPTED);
    }

    #[test]
    fn cutover_matches_an_adopted_decision_to_the_giver() {
        let commit = home_commit(&[0x22, 2, 0x0a, 0]);
        let debt = BTreeSet::from([(ShardId::HOME, V)]);
        let matching = adopted(ShardId::HOME, commit.clone());
        assert!(check_retained([Ok((FrameStream::Home, &matching))], debt.clone()).is_ok());

        let wrong_giver = adopted(ShardId(1), commit);
        let refused = check_retained([Ok((FrameStream::Home, &wrong_giver))], debt).unwrap_err();
        assert_eq!(refused.code, rtdb_log::errors::LOG_CORRUPTED);
    }

    #[test]
    fn cutover_legacy_checkpoint_cannot_distinguish_owed_and_plain_grants() {
        use crate::shard_placement::ShardPlacement;
        use rtdb_format::log_record::shard::PlaceRange;

        let owner = ShardId(1);
        let database = uuid::Uuid::from_bytes([7; 16]);
        let placement = ShardPlacement::default().fold_record(&ShardRecord::Prepare { shard: owner, database, capacity: 16 }, 3).unwrap()
            .fold_record(&ShardRecord::Stream { shard: owner, database }, 5).unwrap()
            .fold_record(&ShardRecord::Place {
                places: vec![PlaceRange::Prefixes { start: 5u32.to_be_bytes(), end: Some(6u32.to_be_bytes()) }],
                shard: owner, epoch: 1, seat: None,
            }, 6).unwrap();
        let mark = |owed| {
            let last_grant = LastGrant::Full(vec![MarkGrant { shard: owner, version: V.0, owed }]);
            let fold = placement.compose_mark_fold(12, 20, 200, 0, grant_listing(&last_grant, &grant_bounds(&last_grant)), &[], 1, 12).unwrap();
            ShardRecord::Mark {
                w: 12, lease_v: 20, lease_t: 200, lease_r: 0, last_grant, issued: vec![], home_epoch: 1,
                fold, time_floor: None, tenure_from: None,
            }
        };
        let grant = mark(None);
        let debt = mark(Some(ShardId::HOME));
        assert_ne!(grant, debt);
        let section = Framed::encode(&rtdb_shard_proof::PlacedRecordFacts.encode(&debt).unwrap()).unwrap().into_untyped();
        assert!(matches!(
            scan_xact_cutover(&section).unwrap(),
            XactCutoverScan::Mark { through: 12, last_grant: LastGrant::Full(grants) }
                if grants[0].owed == Some(ShardId::HOME)
        ));
        let plain_root = placement.fold_record(&grant, 12).unwrap();
        let owed_root = placement.fold_record(&debt, 12).unwrap();
        assert_eq!(plain_root.last_grant(owner), Some(V.0));
        assert_eq!(plain_root.encode_placement().unwrap(), owed_root.encode_placement().unwrap());
        for root in [&plain_root, &owed_root] {
            let refused = retained_mark_debt(root.mark_w(), std::iter::empty()).unwrap_err();
            assert_eq!(refused.code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);
            assert_eq!(refused.context.get("reason"), Some(&"xact-in-flight-at-cutover".into()));
        }
    }

    #[test]
    fn cutover_scoped_debt_uses_a_checkpoint_and_only_its_physical_suffix() {
        let coordinator = ShardId(1);
        let scope = || rtdb_shard_proof::record::ScopedErase {
            units: vec![rtdb_value::unit_digest::UnitAnchorKey::of(b"scoped-cutover").unwrap()],
            plan: [7; 32],
            resolves: None,
        };
        let grant = |v, marked| ShardRecord::ScopedGrant {
            v, coordinator, participants: vec![coordinator], scope: scope(), marked,
        };
        let opening = prepared().fold_record(&grant(10, 0), 9).unwrap();
        let classify = |v, marked| {
            let frame = Framed::encode(&rtdb_shard_proof::PlacedRecordFacts.encode(&grant(v, marked)).unwrap()).unwrap().into_untyped();
            let operation = scan_xact_cutover(&frame).unwrap();
            assert_eq!(operation, XactCutoverScan::ScopedGrant { coordinator, v, marked });
            (FrameStream::Control, operation)
        };
        let covered = classify(8, 0);
        let later = classify(14, 10);
        let through = Lsn(4);
        let early = [(Lsn(3), covered.0, &covered.1)];
        let checkpoint_debt = retained_scoped_debt((&opening, through), None, early.into_iter()).unwrap();
        assert_eq!(checkpoint_debt, BTreeSet::from([(coordinator, Version(10))]));
        assert_eq!(finish(checkpoint_debt).unwrap_err().code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);

        let suffix = [(Lsn(3), covered.0, &covered.1), (Lsn(5), later.0, &later.1)];
        assert_eq!(retained_scoped_debt((&opening, through), None, suffix.into_iter()).unwrap(),
            BTreeSet::from([(coordinator, Version(14))]));
        assert!(retained_scoped_debt((&opening, through), Some(Version(14)), suffix.into_iter()).unwrap().is_empty());
    }

    #[test]
    fn cutover_requires_a_full_mark_and_suffix_covering_the_legacy_checkpoint() {
        let normal = LastGrant::Full(vec![MarkGrant {
            shard: ShardId(1), version: V.0, owed: None,
        }]);
        let owed = LastGrant::Delta(vec![MarkGrant {
            shard: ShardId(1), version: V.0, owed: Some(ShardId::HOME),
        }]);

        assert!(retained_mark_debt(Some(12), [(11, &normal)].into_iter()).is_err());
        assert!(retained_mark_debt(Some(12), [(12, &owed)].into_iter()).is_err());
        assert_eq!(
            retained_mark_debt(Some(12), [(11, &normal), (12, &owed)].into_iter()).unwrap(),
            BTreeSet::from([(ShardId::HOME, V)]),
        );
        assert!(
            retained_mark_debt(Some(12), [(11, &normal), (12, &owed), (13, &normal)].into_iter())
                .unwrap().is_empty()
        );
        assert!(retained_mark_debt(None, std::iter::empty()).unwrap().is_empty());
    }
}
