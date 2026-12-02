use bytes::Bytes;
use rtdb_crypt::{Context, Generation, Kms, RecoveryKeyHold, tokens::{PORTABLE_PAGE_LIFETIME, WrappedPageKey}};
use rtdb_db::{InstalledBackup, VerifiedBackup};
use rtdb_store::{StoredPageKeys, StoredTokenKeys};
use sha2::{Digest, Sha256};

use super::{BTreeMap, Clock, FileKms, HistoryId, IoRegion, ObjectKey, ObjectStore, Result, Stage, SystemClock,
    Uuid, stage_source, Arc};

const RESERVED_PAGES: &[u8] = b"RTDB-RP\x01";
const MAX_RESERVED_PAGES: usize = 1 << 20;
const MAX_PAGE_TRANSFER_BYTES: usize = MAX_RESERVED_PAGES + (4 << 10);
const SOURCE_GRANT_DRAIN_MICROS: i64 = 5_005_000;

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::multi::portable_backup) struct ReservedPageKeys {
    pub(in crate::multi::portable_backup) history: HistoryId,
    pub(in crate::multi::portable_backup) through: u64,
    pub(in crate::multi::portable_backup) keys: Vec<WrappedPageKey>,
}

impl ReservedPageKeys {
    const PREFIX_BYTES: usize = RESERVED_PAGES.len() + 4;
    pub(super) const MAX_FRAME: usize = MAX_RESERVED_PAGES + Self::PREFIX_BYTES;

    pub(super) fn encode(&self, archive: Vec<u8>) -> Result<Bytes> {
        let bytes = serde_json::to_vec(self).map_err(|_| stage_source())?;
        if bytes.len() > MAX_RESERVED_PAGES { return Err(stage_source()); }
        let mut framed = Vec::with_capacity(archive.len() + bytes.len() + 4 + RESERVED_PAGES.len());
        framed.extend_from_slice(RESERVED_PAGES);
        framed.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        framed.extend_from_slice(&bytes);
        framed.extend_from_slice(&archive);
        Ok(Bytes::from(framed))
    }

    pub(in crate::multi::portable_backup) fn split(archive: &[u8]) -> Result<(&[u8], Option<Self>)> {
        let Some(length) = Self::encoded_length(archive)? else { return Ok((archive, None)); };
        let (keys, archive) = archive.split_at_checked(length).ok_or_else(stage_source)?;
        let keys = &keys[Self::PREFIX_BYTES..];
        let keys = serde_json::from_slice(keys).map_err(|_| stage_source())?;
        Ok((archive, Some(keys)))
    }

    fn encoded_length(prefix: &[u8]) -> Result<Option<usize>> {
        let Some(body) = prefix.strip_prefix(RESERVED_PAGES) else { return Ok(None); };
        let (length, _) = body.split_first_chunk::<4>().ok_or_else(stage_source)?;
        let length = u32::from_be_bytes(*length) as usize;
        if length == 0 || length > MAX_RESERVED_PAGES { return Err(stage_source()); }
        Ok(Some(Self::PREFIX_BYTES + length))
    }

    pub(in crate::multi::portable_backup) async fn read(
        uploads: &rtdb_s3::StagingUploads, version: &rtdb_types::PhysicalObjectVersion, archive_size: usize,
    ) -> Result<Self> {
        if archive_size <= Self::PREFIX_BYTES { return Err(stage_source()); }
        let head = uploads.read_reserved_archive_prefix(version, Self::PREFIX_BYTES).await?;
        let length = Self::encoded_length(&head)?.filter(|length| *length < archive_size).ok_or_else(stage_source)?;
        let prefix = uploads.read_reserved_archive_prefix(version, length).await?;
        Self::split(&prefix)?.1.ok_or_else(stage_source)
    }
}

impl Stage {
    pub(super) async fn verify_staged_page_keys(
        &self, store: Arc<dyn ObjectStore>, keys: &FileKms, incarnation: Uuid, backup: &InstalledBackup, history: Option<HistoryId>,
    ) -> Result<Option<HistoryId>> {
        if history.is_some() != backup.page_custody().is_some() { return Err(stage_source()); }
        let Some(history) = history else { return Ok(None); };
        let installed = StoredPageKeys::new(store, incarnation, history.uuid());
        let verified = installed.verify_installation(keys, backup.source_basis().position(), None, None).await?.ok_or_else(stage_source)?;
        if Some(installed.custody_commitment(&verified.versions)?) != backup.page_custody()
            || backup.page_keys_unreadable_by().is_some_and(|deadline| Some(deadline) != verified.unreadable_by)
        {
            return Err(stage_source());
        }
        Ok(Some(history))
    }

    pub(super) async fn stage_page_keys(
        &self, store: Arc<dyn ObjectStore>, keys: &FileKms, incarnation: Uuid, backup: &VerifiedBackup,
        history: Option<HistoryId>, reserved: Option<&ReservedPageKeys>, uploads: &rtdb_s3::StagingUploads, can_write: bool,
    ) -> Result<Option<([u8; 32], Option<i64>)>> {
        let through = backup.source_basis().position();
        if reserved.is_some_and(|reserved| Some(reserved.history) != history || reserved.through != through) {
            return Err(stage_source());
        }
        let Some(history) = history else { return Ok(None); };
        let installed = StoredPageKeys::new(store.clone(), incarnation, history.uuid());
        let chosen;
        let captured = match (reserved, can_write) {
            (Some(reserved), _) => Some(reserved.keys.as_slice()),
            (None, false) => None,
            (None, true) => {
                chosen = self.choose_page_transfer(store.as_ref(), keys, incarnation, history, backup, uploads).await?;
                if chosen.history != history || chosen.through != through { return Err(stage_source()); }
                Some(chosen.keys.as_slice())
            }
        };
        let verified = match installed.verify_installation(keys, through, None, captured).await? {
            Some(verified) => verified,
            None if can_write => {
                installed.install(captured.ok_or_else(stage_source)?.to_vec(), keys).await?;
                installed.verify_installation(keys, through, None, captured).await?.ok_or_else(stage_source)?
            }
            None => return Err(stage_source()),
        };
        Ok(Some((installed.custody_commitment(&verified.versions)?, verified.unreadable_by)))
    }

    async fn choose_page_transfer(
        &self, store: &dyn ObjectStore, keys: &FileKms, incarnation: Uuid, history: HistoryId,
        backup: &VerifiedBackup, uploads: &rtdb_s3::StagingUploads,
    ) -> Result<ReservedPageKeys> {
        let custody = StoredPageKeys::custody_generation(incarnation);
        let through = backup.source_basis().position();
        let mut digest = Sha256::new();
        digest.update(b"rtdb.recovery/page-transfer/v1\0");
        digest.update(self.operation.operation_id.as_bytes());
        digest.update(backup.manifest_sha256());
        digest.update(history.uuid().as_bytes());
        digest.update(through.to_be_bytes());
        let context = Context::CustodyValue { binding: digest.finalize().into() };
        let path = uploads.page_transfer_key();
        if let Some(chosen) = read_page_transfer(store, path, keys, custody, context).await? { return Ok(chosen); }
        let now = SystemClock.now();
        keys.create(custody).await?;
        let captured = match backup.transfer_archived_page_keys(keys, custody, history.uuid(), now, transfer_deadline(now)?).await? {
            Some(keys) => ReservedPageKeys { history, through, keys },
            None => self.capture_page_keys(keys, incarnation, through, history).await?,
        };
        let encoded = captured.encode(Vec::new())?;
        let encrypted = rtdb_crypt::seal(keys, custody, context, &encoded).await?;
        if encrypted.len() > MAX_PAGE_TRANSFER_BYTES { return Err(stage_source()); }
        let written = uploads.choose_page_transfer(encrypted.into()).await;
        match read_page_transfer(store, path, keys, custody, context).await? {
            Some(chosen) => Ok(chosen),
            None => { written?; Err(stage_source()) }
        }
    }

    pub(super) async fn capture_page_keys(
        &self, keys: &dyn Kms, incarnation: Uuid, through: u64, history: HistoryId,
    ) -> Result<ReservedPageKeys> {
        let original = self.operation.predecessor.incarnation;
        let now = SystemClock.now();
        let deadline = transfer_deadline(now)?;
        let custody = StoredPageKeys::custody_generation(incarnation);
        keys.create(custody).await?;
        let io = IoRegion::new();
        let copied = async {
            let source = self.source.objects.open(&ObjectKey::new("multi")?, &BTreeMap::new(), io.clone()).await?;
            let vault = FileKms::open(&self.source_key_vault, || SystemClock.now().0)?;
            let source_tokens = StoredTokenKeys::new(source.clone(), format!("~rtdb-v1/{}", original.simple()), original, 1);
            let source_pages = StoredPageKeys::new(source, original, history.uuid());
            let mut portable = Vec::new();
            for key in source_tokens.readable_page_keys(&vault, history.uuid()).await? {
                portable.push(key.expiring_by(deadline).wrap(keys, custody, through).await?);
            }
            for key in source_pages.readable(&vault, now).await? {
                portable.push(key.expiring_by(deadline).wrap(keys, custody, through).await?);
            }
            Ok(ReservedPageKeys { history, through, keys: portable })
        }.await;
        io.close_and_wait().await;
        copied
    }
}

async fn read_page_transfer(
    store: &dyn ObjectStore, path: &ObjectKey, keys: &FileKms, custody: Generation, context: Context,
) -> Result<Option<ReservedPageKeys>> {
    let size = match store.head_fresh(path).await {
        Ok(meta) => usize::try_from(meta.size).ok().filter(|size| *size > 0 && *size <= MAX_PAGE_TRANSFER_BYTES).ok_or_else(stage_source)?,
        Err(rtdb_storage::Error::MissingObject(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let encrypted = store.get_fresh_exact(path, size).await?;
    let opened = rtdb_crypt::open(keys, custody.database, context, &encrypted).await?;
    if opened.generation != custody { return Err(stage_source()); }
    let (tail, captured) = ReservedPageKeys::split(&opened.bytes)?;
    if !tail.is_empty() { return Err(stage_source()); }
    captured.map(Some).ok_or_else(stage_source)
}

fn transfer_deadline(now: rtdb_types::Timestamp) -> Result<rtdb_types::Timestamp> {
    let micros = PORTABLE_PAGE_LIFETIME.as_micros() as i64 + SOURCE_GRANT_DRAIN_MICROS;
    Ok(rtdb_types::Timestamp(now.0.checked_add(micros).ok_or_else(stage_source)?))
}

pub(in crate::multi::portable_backup) fn page_key_abandonment(hold: RecoveryKeyHold) -> RecoveryKeyHold {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.recovery.abandoned-page-custody/v1\0");
    digest.update(hold.authority.as_bytes());
    digest.update(hold.operation.as_bytes());
    digest.update(hold.generation.database.as_bytes());
    RecoveryKeyHold { installation_sha256: digest.finalize().into(),
        generation: StoredPageKeys::custody_generation(hold.generation.database), ..hold }
}
