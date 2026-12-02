use bytes::Bytes;
use rtdb_crypt::{Kms, RecoveryKeyHold, tokens::{PORTABLE_PAGE_LIFETIME, WrappedPageKey}};
use rtdb_store::{StoredPageKeys, StoredTokenKeys};
use sha2::{Digest, Sha256};

use super::{BTreeMap, Clock, FileKms, HistoryId, IoRegion, ObjectKey, ObjectStore, Result, Stage, SystemClock,
    Uuid, stage_source, Arc};

const RESERVED_PAGES: &[u8] = b"RTDB-RP\x01";
const MAX_RESERVED_PAGES: usize = 1 << 20;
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
        &self, store: Arc<dyn ObjectStore>, keys: &FileKms, incarnation: Uuid, through: u64, history: Option<HistoryId>,
    ) -> Result<Option<HistoryId>> {
        let Some(history) = history else { return Ok(None); };
        let installed = StoredPageKeys::new(store, incarnation, history.uuid());
        Ok(installed.verify_installation(keys, through, None, None).await?.map(|_| history))
    }

    pub(super) async fn stage_page_keys(
        &self, store: Arc<dyn ObjectStore>, keys: &FileKms, incarnation: Uuid, through: u64,
        history: Option<HistoryId>, reserved: Option<&ReservedPageKeys>, can_write: bool,
    ) -> Result<Option<HistoryId>> {
        if reserved.is_some_and(|reserved| Some(reserved.history) != history || reserved.through != through) {
            return Err(stage_source());
        }
        let Some(history) = history else { return Ok(None); };
        let installed = StoredPageKeys::new(store, incarnation, history.uuid());
        let expected = reserved.map(|reserved| reserved.keys.as_slice());
        if installed.verify_installation(keys, through, None, expected).await?.is_some() { return Ok(Some(history)); }
        if !can_write { return Ok(None); }

        let captured = match reserved {
            Some(reserved) => reserved.keys.clone(),
            None => self.capture_page_keys(keys, incarnation, through, history).await?.keys,
        };
        installed.install(captured, keys).await?;
        installed.verify_installation(keys, through, None, expected).await?.ok_or_else(stage_source)?;
        Ok(Some(history))
    }

    pub(super) async fn capture_page_keys(
        &self, keys: &dyn Kms, incarnation: Uuid, through: u64, history: HistoryId,
    ) -> Result<ReservedPageKeys> {
        let original = self.operation.predecessor.incarnation;
        let now = SystemClock.now();
        let deadline = rtdb_types::Timestamp(now.0.checked_add(PORTABLE_PAGE_LIFETIME.as_micros() as i64 + SOURCE_GRANT_DRAIN_MICROS)
            .ok_or_else(stage_source)?);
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
            for inherited in source_pages.inherited().await? {
                let key = match inherited.open(&vault, inherited.id(), now).await {
                    Ok(key) => key,
                    Err(error) if matches!(error.code.as_str(), "rtdb/cursor-expired" | "rtdb/erased-under-view") => continue,
                    Err(error) => return Err(error),
                };
                portable.push(key.expiring_by(deadline).wrap(keys, custody, through).await?);
            }
            Ok(ReservedPageKeys { history, through, keys: portable })
        }.await;
        io.close_and_wait().await;
        copied
    }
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
