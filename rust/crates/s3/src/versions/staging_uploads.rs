use serde::{Deserialize, Serialize};
use uuid::Uuid;

use rtdb_storage::{Error, ObjectKey, remote::PublicationJournal};

use super::{ByteStream, ProvideErrorMetadata, Result, VersionedInventory, strong_entity_tag, unavailable, valid_object_version};
use rtdb_types::PhysicalObjectVersion;

pub struct StagedReplayBase {
    pub version: PhysicalObjectVersion,
    pub bytes: usize,
    tag: String,
}

const ATTEMPTS: usize = 12;
const MAX_RECORD_BYTES: usize = 8192;

#[derive(Clone)]
pub struct StagingUploads {
    provider: VersionedInventory,
    control: String,
    source_archive: ObjectKey,
    reserved_archive: ObjectKey,
    replay_base: ObjectKey,
    page_transfer: ObjectKey,
    order: ObjectKey,
    candidate: Uuid,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Ledger {
    owner: Option<Uuid>,
    active: Option<Upload>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Upload {
    key: String,
    attempt: Uuid,
    id: String,
}

struct StagingWriter {
    scope: StagingUploads,
    owner: Uuid,
}

impl VersionedInventory {
    pub fn staging_uploads(&self, authority: Uuid, candidate: Uuid) -> Result<StagingUploads> {
        if authority.is_nil() || candidate.is_nil() || self.terminal_allocation.is_some() {
            return Err(invalid());
        }
        let key = ObjectKey::new(format!("recovery-custody/{authority}/{candidate}/staging-uploads"))?;
        Ok(StagingUploads {
            provider: self.clone(),
            control: self.object_path(&key)?.to_string(),
            source_archive: StagingUploads::archive_key(authority, candidate)?,
            reserved_archive: ObjectKey::new(format!("recovery-custody/{authority}/{candidate}/source-archive/reserved-tail"))?,
            replay_base: ObjectKey::new(format!("recovery-custody/{authority}/{candidate}/source-archive/replay-base"))?,
            page_transfer: ObjectKey::new(format!("recovery-custody/{authority}/{candidate}/source-archive/page-transfer"))?,
            order: ObjectKey::new(format!("recovery-custody/{authority}/{candidate}/staging"))?,
            candidate,
        })
    }
}

impl StagingUploads {
    pub async fn choose_order(&self, bytes: bytes::Bytes) -> Result<bool> {
        let path = self.provider.object_path(&self.order)?;
        self.put_control(path.as_ref(), ByteStream::from(bytes), None).await
    }

    pub fn archive_key(authority: Uuid, candidate: Uuid) -> Result<ObjectKey> {
        Ok(ObjectKey::new(format!("recovery-custody/{authority}/{candidate}/source-archive/backup"))?)
    }

    pub fn source_archive_key(&self) -> &ObjectKey {
        &self.source_archive
    }

    /// Only one encrypted source archive can be chosen for a candidate.
    pub async fn choose_source_archive(&self, bytes: bytes::Bytes) -> Result<bool> {
        let path = self.provider.object_path(&self.source_archive)?;
        self.put_control(path.as_ref(), ByteStream::from(bytes), None).await
    }

    pub fn page_transfer_key(&self) -> &ObjectKey { &self.page_transfer }

    pub async fn choose_page_transfer(&self, bytes: bytes::Bytes) -> Result<bool> {
        let path = self.provider.object_path(&self.page_transfer)?;
        self.put_control(path.as_ref(), ByteStream::from(bytes), None).await
    }

    pub fn selected_archive_key(&self, version: &PhysicalObjectVersion) -> Result<&ObjectKey> {
        if self.provider.observed_path(&self.reserved_archive, version).is_ok() {
            return Ok(&self.reserved_archive);
        }
        self.provider.observed_path(&self.source_archive, version)?;
        Ok(&self.source_archive)
    }

    pub async fn reserve_source_archive(&self, bytes: bytes::Bytes) -> Result<PhysicalObjectVersion> {
        if bytes.is_empty() { return Err(invalid()); }
        let path = self.provider.object_path(&self.reserved_archive)?;
        for _ in 0..ATTEMPTS {
            let head = self.archive_head(path.as_ref()).await?;
            let tag = match &head {
                Some(head) if head.content_length() == Some(0) => return Err(invalid()),
                Some(head) => Some(head.e_tag().filter(|tag| strong_entity_tag(tag)).ok_or_else(invalid)?),
                None => None,
            };
            if let Some(written) = self.put_control_record(path.as_ref(), ByteStream::from(bytes.clone()), tag).await? {
                let version = written.version_id().filter(|version| valid_object_version(version.as_bytes()))
                    .ok_or_else(invalid)?;
                return Ok(PhysicalObjectVersion {
                    namespace: self.provider.namespace.clone(), key: path.to_string(), version: version.to_owned(),
                });
            }
        }
        Err(contention())
    }

    pub async fn read_reserved_archive(&self, version: &PhysicalObjectVersion, bytes: usize) -> Result<bytes::Bytes> {
        self.provider.observed_path(&self.reserved_archive, version)?;
        let store = self.provider.pinned_read_store(std::slice::from_ref(version))?;
        Ok(store.get_fresh_exact(&self.reserved_archive, bytes).await?)
    }

    pub async fn read_reserved_archive_prefix(&self, version: &PhysicalObjectVersion, bytes: usize) -> Result<bytes::Bytes> {
        self.provider.observed_path(&self.reserved_archive, version)?;
        let store = self.provider.pinned_read_store(std::slice::from_ref(version))?;
        Ok(store.get_range(&self.reserved_archive, 0..bytes as u64).await?)
    }

    pub fn replay_base_key(&self) -> &ObjectKey {
        &self.replay_base
    }

    pub async fn choose_replay_base(&self, bytes: bytes::Bytes) -> Result<bool> {
        let path = self.provider.object_path(&self.replay_base)?;
        self.put_control(path.as_ref(), ByteStream::from(bytes), None).await
    }

    pub async fn observe_replay_base(&self) -> Result<Option<StagedReplayBase>> {
        let path = self.provider.object_path(&self.replay_base)?;
        let head = self.provider.client.head_object()
            .bucket(&self.provider.namespace.bucket).key(path.as_ref())
            .set_request_payer(self.provider.request_payer.clone()).send().await;
        let head = match head {
            Ok(head) => head,
            Err(error) if error.as_service_error().is_some_and(|error| error.is_not_found()) => return Ok(None),
            Err(error) => return Err(unavailable(format!("Reading the prepared replay base failed: {error}"))),
        };
        let bytes = head.content_length().and_then(|bytes| usize::try_from(bytes).ok()).ok_or_else(invalid)?;
        if bytes == 0 { return Err(invalid()); }
        let version = head.version_id().filter(|version| valid_object_version(version.as_bytes())).ok_or_else(invalid)?;
        let tag = head.e_tag().filter(|tag| strong_entity_tag(tag)).ok_or_else(invalid)?;
        Ok(Some(StagedReplayBase {
            version: PhysicalObjectVersion {
                namespace: self.provider.namespace.clone(), key: path.to_string(), version: version.to_owned(),
            },
            bytes,
            tag: tag.to_owned(),
        }))
    }

    pub async fn refresh_replay_base(&self, previous: &StagedReplayBase, bytes: bytes::Bytes) -> Result<bool> {
        let path = self.provider.observed_path(&self.replay_base, &previous.version)?;
        self.put_control(path.as_ref(), ByteStream::from(bytes), Some(&previous.tag)).await
    }

    pub async fn read_replay_base(&self, version: &PhysicalObjectVersion, bytes: usize) -> Result<bytes::Bytes> {
        self.provider.observed_path(&self.replay_base, version)?;
        let store = self.provider.pinned_read_store(std::slice::from_ref(version))?;
        Ok(store.get_fresh_exact(&self.replay_base, bytes).await?)
    }

    pub async fn retire_source_archive(&self) -> Result<()> {
        self.retire_archive(&self.reserved_archive).await?;
        self.retire_archive(&self.replay_base).await?;
        self.retire_archive(&self.page_transfer).await?;
        self.retire_archive(&self.source_archive).await
    }

    async fn retire_archive(&self, key: &ObjectKey) -> Result<()> {
        let path = self.provider.object_path(key)?;
        for _ in 0..ATTEMPTS {
            let head = self.archive_head(path.as_ref()).await?;
            let tag = match &head {
                Some(head) if head.content_length() == Some(0) => {
                    let retired = head.version_id().ok_or_else(invalid)?;
                    for version in self.provider.data_versions(key).await? {
                        if version.version != retired {
                            self.provider.retire_observed_version(key, &version).await?;
                        }
                    }
                    return Ok(());
                }
                Some(head) => Some(head.e_tag().filter(|tag| strong_entity_tag(tag)).ok_or_else(invalid)?),
                None => None,
            };
            self.put_control(path.as_ref(), ByteStream::from_static(b""), tag).await?;
        }
        Err(contention())
    }

    async fn archive_head(&self, key: &str) -> Result<Option<aws_sdk_s3::operation::head_object::HeadObjectOutput>> {
        let result = self.provider.client.head_object().bucket(&self.provider.namespace.bucket).key(key)
            .set_request_payer(self.provider.request_payer.clone()).send().await;
        match result {
            Ok(head) => Ok(Some(head)),
            Err(error) if error.as_service_error().is_some_and(|error| error.is_not_found()) => Ok(None),
            Err(error) => Err(unavailable(format!("Reading a staged archive failed: {error}"))),
        }
    }

    pub async fn begin(&self) -> Result<Option<std::sync::Arc<dyn PublicationJournal>>> {
        let owner = Uuid::new_v4();
        if !self.change_owner(Some(owner)).await? {
            return Ok(None);
        }
        Ok(Some(std::sync::Arc::new(StagingWriter { scope: self.clone(), owner })))
    }

    pub async fn close(&self) -> Result<()> {
        self.change_owner(None).await.map(drop)
    }

    pub async fn require_closed(&self) -> Result<()> {
        if self.is_closed().await? {
            return Ok(());
        }
        Err(invalid())
    }

    pub async fn is_closed(&self) -> Result<bool> {
        Ok(matches!(self.read().await?, Some((Ledger { owner: None, active: None }, _))))
    }

    pub async fn purge_abandoned(&self) -> Result<()> {
        self.require_closed().await?;
        self.provider.purge(&ObjectKey::new(format!("db/{}", self.candidate))?).await?;
        self.provider.purge(&ObjectKey::new(format!("~rtdb-v1/{}/keys", self.candidate.simple()))?).await?;
        self.retire_source_archive().await
    }

    async fn change_owner(&self, owner: Option<Uuid>) -> Result<bool> {
        self.provider.require_versioned().await?;
        for _ in 0..ATTEMPTS {
            let (active, tag) = match self.read().await? {
                Some((observed, tag)) => {
                    if observed.owner.is_none() {
                        if owner.is_none() {
                            self.drain(observed.active).await?;
                        }
                        return Ok(false);
                    }
                    (observed.active, Some(tag))
                }
                None => (None, None),
            };
            let next = Ledger { owner, active };
            if self.write(&next, tag.as_deref()).await? {
                self.drain(next.active).await?;
                return Ok(true);
            }
        }
        Err(contention())
    }

    async fn drain(&self, active: Option<Upload>) -> Result<()> {
        if let Some(upload) = active {
            let key = self.validate(&upload)?;
            self.provider.abort_publication(&key, &upload.id).await?;
            self.clear(&upload).await?;
        }
        Ok(())
    }

    async fn admit(&self, owner: Uuid, upload: Upload) -> Result<()> {
        self.validate(&upload)?;
        for _ in 0..ATTEMPTS {
            let (mut state, tag) = self.read().await?.ok_or_else(invalid)?;
            if state.owner != Some(owner) {
                return Err(invalid());
            }
            if let Some(active) = state.active {
                return if active == upload { Ok(()) } else { Err(contention()) };
            }
            state.active = Some(upload.clone());
            if self.write(&state, Some(&tag)).await? {
                return Ok(());
            }
        }
        Err(contention())
    }

    async fn clear(&self, upload: &Upload) -> Result<()> {
        self.validate(upload)?;
        for _ in 0..ATTEMPTS {
            let Some((mut state, tag)) = self.read().await? else { return Ok(()); };
            if state.active.as_ref() != Some(upload) {
                return Ok(());
            }
            state.active = None;
            if self.write(&state, Some(&tag)).await? {
                return Ok(());
            }
        }
        Err(contention())
    }

    fn validate(&self, upload: &Upload) -> Result<ObjectKey> {
        let key = ObjectKey::new(upload.key.as_str())?;
        let data = format!("db/{}/", self.candidate);
        let tokens = format!("~rtdb-v1/{}/keys/", self.candidate.simple());
        if !(upload.key.starts_with(&data) || upload.key.starts_with(&tokens))
            || upload.attempt.is_nil() || upload.id.is_empty() || upload.id.len() > 2048
        {
            return Err(invalid());
        }
        Ok(key)
    }

    async fn read(&self) -> Result<Option<(Ledger, String)>> {
        let reply = self.provider.client.get_object()
            .bucket(&self.provider.namespace.bucket).key(&self.control)
            .set_request_payer(self.provider.request_payer.clone()).send().await;
        let mut body = match reply {
            Ok(body) => body,
            Err(error) if error.as_service_error().is_some_and(|error| error.is_no_such_key()) => return Ok(None),
            Err(error) => return Err(unavailable(format!("Reading the staging upload ledger failed: {error}"))),
        };
        let tag = body.e_tag().filter(|tag| strong_entity_tag(tag)).ok_or_else(invalid)?.to_owned();
        let mut bytes = Vec::new();
        while let Some(chunk) = body.body.next().await {
            let chunk = chunk.map_err(|error| unavailable(format!("Reading the staging upload record failed: {error}")))?;
            if chunk.len() > MAX_RECORD_BYTES - bytes.len() {
                return Err(invalid());
            }
            bytes.extend_from_slice(&chunk);
        }
        let state: Ledger = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        if state.owner.is_some_and(|owner| owner.is_nil()) {
            return Err(invalid());
        }
        if let Some(upload) = &state.active {
            self.validate(upload)?;
        }
        Ok(Some((state, tag)))
    }

    async fn write(&self, state: &Ledger, tag: Option<&str>) -> Result<bool> {
        let encoded = serde_json::to_vec(state).map_err(|_| invalid())?;
        if encoded.len() > MAX_RECORD_BYTES { return Err(invalid()); }
        self.put_control(&self.control, ByteStream::from(encoded), tag).await
    }

    async fn put_control(&self, key: &str, body: ByteStream, tag: Option<&str>) -> Result<bool> {
        self.put_control_record(key, body, tag).await.map(|written| written.is_some())
    }

    async fn put_control_record(
        &self, key: &str, body: ByteStream, tag: Option<&str>,
    ) -> Result<Option<aws_sdk_s3::operation::put_object::PutObjectOutput>> {
        let put = self.provider.client.put_object()
            .bucket(&self.provider.namespace.bucket).key(key)
            .set_request_payer(self.provider.request_payer.clone()).body(body);
        let reply = match tag {
            Some(tag) => put.if_match(tag),
            None => put.if_none_match("*"),
        }.send().await;
        match reply {
            Ok(written) => Ok(Some(written)),
            Err(error) if error.as_service_error().and_then(|error| error.code()).is_some_and(|code|
                matches!(code, "PreconditionFailed" | "ConditionalRequestConflict")) => Ok(None),
            Err(error) => Err(unavailable(format!("Updating the staging upload ledger failed: {error}"))),
        }
    }
}

#[async_trait::async_trait]
impl PublicationJournal for StagingWriter {
    async fn admit(&self, key: &ObjectKey, attempt: Uuid, upload: &str) -> rtdb_storage::Result<()> {
        self.scope.admit(self.owner, Upload { key: key.to_string(), attempt, id: upload.to_owned() }).await
            .map_err(|error| Error::Closed(error.to_string()))
    }

    async fn settle(&self, key: &ObjectKey, attempt: Uuid, upload: &str, _: bool) -> rtdb_storage::Result<()> {
        self.scope.clear(&Upload { key: key.to_string(), attempt, id: upload.to_owned() }).await
            .map_err(|error| Error::Closed(error.to_string()))
    }
}

fn invalid() -> rtdb_types::Anomaly {
    unavailable("The staging upload scope is closed or its provider record is invalid")
}

fn contention() -> rtdb_types::Anomaly {
    unavailable("The staging upload scope is busy")
}
