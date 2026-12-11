//! Lineage keys: one per fork family, wrapped by KMS and stored in the key home. A fork shares its parent's lineage key
//! and keyrings, so a change to a keyring reaches every member of the family with nothing running.

use std::sync::Arc;

use keyhome::{BootClock, Error, Key32, KeyHome, Kms, L_KEY, LeaseClock, Result};
use logkeeper_proto::Bucket;

use super::{LineageId, custody, hex, leases::Leases, page};

/// The two-region key home. Only lineage-key destruction uses the raw bucket deletes.
pub struct PublicationKeyHome {
    home: Arc<KeyHome>,
    primary: Arc<dyn Bucket>,
    replica: Arc<dyn Bucket>,
}

impl PublicationKeyHome {
    pub async fn open(
        domain: &str,
        primary: Arc<dyn Bucket>,
        replica: Arc<dyn Bucket>,
    ) -> Result<Self> {
        let home =
            Arc::new(KeyHome::open(domain, Arc::clone(&primary), Arc::clone(&replica)).await?);
        Ok(Self {
            home,
            primary,
            replica,
        })
    }

    pub fn storage(&self) -> &Arc<KeyHome> {
        &self.home
    }

    pub(crate) fn primary(&self) -> &Arc<dyn Bucket> {
        &self.primary
    }

    pub(crate) fn replica(&self) -> &Arc<dyn Bucket> {
        &self.replica
    }

    async fn delete_lineage(&self, lineage: LineageId) -> Result<()> {
        let path = format!("keys/{}/{}", self.home.domain(), path(lineage));
        self.primary.delete(&path).await?;
        self.replica.delete(&path).await?;
        Ok(())
    }
}

fn path(lineage: LineageId) -> String {
    format!("lineage/{}", hex(&lineage.0))
}

/// A create-only marker under the key's path, where IAM denies deletion.
fn destroyed(lineage: LineageId) -> String {
    format!("{}/destroyed", path(lineage))
}

fn context(lineage: LineageId) -> Vec<u8> {
    [&b"rtdb/keyhome/lineage/v1/"[..], &lineage.0].concat()
}

pub struct LineageSecrets {
    home: Arc<PublicationKeyHome>,
    kms: Arc<dyn Kms>,
    leases: Leases<LineageId, Key32>,
}

impl LineageSecrets {
    pub fn new(home: Arc<PublicationKeyHome>, kms: Arc<dyn Kms>) -> Self {
        Self::with_clock(home, kms, Arc::new(BootClock))
    }

    pub fn with_clock(
        home: Arc<PublicationKeyHome>,
        kms: Arc<dyn Kms>,
        clock: Arc<dyn LeaseClock>,
    ) -> Self {
        Self {
            home,
            kms,
            leases: Leases::new(clock),
        }
    }

    pub(super) fn home(&self) -> &KeyHome {
        self.home.storage()
    }

    /// Creates `lineage`'s key, or keeps the one a concurrent creator stored first; refuses [`Error::Destroyed`] for a
    /// lineage whose destruction has begun, checking the marker before and after its write, a key already stored
    /// included. Every refusal on the marker deletes the key from both buckets before it returns: a destruction that
    /// began while it wrote may have deleted before the write landed, and one that stopped between its marker and its
    /// delete left the key behind, so no refused create leaves a key in either bucket. A key already stored, by this
    /// create's earlier attempt or a concurrent creator, is brought into the secondary before this succeeds.
    pub async fn create(&self, lineage: LineageId) -> Result<()> {
        if let Err(refused) = self.require_live(lineage).await {
            return self.refuse(lineage, refused).await;
        }
        if self.home().settle(&path(lineage)).await?.is_none() {
            let key = Key32::random()?;
            let wrapped = self.kms.wrap(&context(lineage), &key).await?;
            match self.home().write(&path(lineage), None, &wrapped).await {
                Ok(()) => {}
                // A concurrent creator stored its key first, and may have failed to follow it; a destruction may since
                // have deleted it, which the marker check below refuses.
                Err(Error::Conflict) => {
                    self.home().settle(&path(lineage)).await?;
                }
                Err(error) => return Err(error),
            }
        }
        if let Err(refused) = self.require_live(lineage).await {
            return self.refuse(lineage, refused).await;
        }
        Ok(())
    }

    /// Refuses a create with `refused`, first deleting the key of a destroyed lineage from both buckets.
    async fn refuse(&self, lineage: LineageId, refused: Error) -> Result<()> {
        if refused == Error::Destroyed {
            self.home.delete_lineage(lineage).await?;
        }
        Err(refused)
    }

    async fn require_live(&self, lineage: LineageId) -> Result<()> {
        match self.home().read(&destroyed(lineage)).await {
            Ok(None) => Ok(()),
            Ok(Some(_)) | Err(Error::Punctured) => Err(Error::Destroyed),
            Err(error) => Err(error),
        }
    }

    /// `lineage`'s key, unwrapped at most [`L_KEY`] ago on the lease clock; concurrent callers share one unwrap. It
    /// never leaves the crate.
    pub(crate) async fn key(&self, lineage: LineageId) -> Result<Key32> {
        let slot = self.leases.slot(lineage);
        let _guard = slot.lock().await;
        if let Some((key, _)) = slot.live() {
            return Ok(key);
        }
        let started = self.leases.now();
        let Some(stored) = self.home().read(&path(lineage)).await? else {
            self.require_live(lineage).await?;
            return Err(Error::NotFound(path(lineage)));
        };
        // A key a racing create wrote after a destruction's marker is not served while it waits to be deleted.
        self.require_live(lineage).await?;
        let key = self.kms.unwrap(&context(lineage), stored.payload()).await?;
        slot.store(key.clone(), started + L_KEY)
            .ok_or_else(|| Error::Busy("lineage key lease elapsed during unwrap".into()))?;
        Ok(key)
    }

    /// A secret shared by every database of `lineage`'s family, derived from its lineage key, for keyed hashes such as
    /// row iids. It is underivable once the lineage key is deleted.
    pub async fn lineage_secret(&self, lineage: LineageId) -> Result<Key32> {
        Ok(page::expand(
            b"rtdb/keyhome/lineage-secret/v1",
            self.key(lineage).await?.as_bytes(),
            &[&lineage.0[..]],
        ))
    }

    /// Destroys `lineage`'s key once nothing of the family remains, which crypto-erases every keyring and keyed iid of
    /// the family. It writes the create-only `destroyed` marker first, so the lineage is never created again, then
    /// deletes the key from both buckets by a plain delete: an overwrite would need If-Match on the key, which would
    /// let the disposing role replace a live family's key. A create that read no marker before this wrote it may land
    /// its key after the delete, so the key is read again and deleted again; that create itself refuses and deletes
    /// the key on reading the marker after its write. A repeat is a completed retry.
    pub async fn delete(&self, lineage: LineageId) -> Result<()> {
        let slot = self.leases.slot(lineage);
        let _guard = slot.lock().await;
        slot.clear();
        match self.home().write(&destroyed(lineage), None, b"").await {
            Ok(()) => {}
            // An earlier attempt, or a concurrent destruction, wrote the marker and may have failed to follow it.
            Err(Error::Conflict) => match self.home().settle(&destroyed(lineage)).await {
                Ok(_) | Err(Error::Punctured) => {}
                Err(error) => return Err(error),
            },
            Err(error) => return Err(error),
        }
        self.home.delete_lineage(lineage).await?;
        if self.home().read(&path(lineage)).await?.is_some() {
            self.home.delete_lineage(lineage).await?;
        }
        Ok(())
    }

    /// Creates `group`'s key, or keeps the one a concurrent creator stored first; refuses [`Error::Punctured`] for a
    /// revoked group. A key already stored is brought into the secondary before this succeeds.
    pub async fn create_custody(
        &self,
        lineage: LineageId,
        origin: [u8; 16],
        group: [u8; 16],
    ) -> Result<()> {
        let path = custody::path(&hex(&lineage.0), origin, group);
        if self.home().settle(&path).await?.is_some() {
            return Ok(());
        }
        let lineage_key = self.key(lineage).await?;
        let sealed = keyhome::seal(
            &lineage_key,
            &custody::context(lineage.0, origin, group),
            Key32::random()?.as_bytes(),
        )?;
        match self.home().write(&path, None, &sealed).await {
            Ok(()) => Ok(()),
            Err(Error::Conflict) => self.home().settle(&path).await?.map(drop).ok_or_else(|| {
                Error::Busy(format!("custody key {path} vanished as it was created"))
            }),
            Err(error) => Err(error),
        }
    }

    /// `group`'s key; [`Error::Punctured`] once it was revoked, and `None` where it was never created.
    pub async fn custody_key(
        &self,
        lineage: LineageId,
        origin: [u8; 16],
        group: [u8; 16],
    ) -> Result<Option<Key32>> {
        let Some(stored) = self
            .home()
            .read(&custody::path(&hex(&lineage.0), origin, group))
            .await?
        else {
            return Ok(None);
        };
        let lineage_key = self.key(lineage).await?;
        let bytes = keyhome::open(
            &lineage_key,
            &custody::context(lineage.0, origin, group),
            stored.payload(),
        )?;
        let bytes: [u8; 32] = bytes
            .try_into()
            .map_err(|_| Error::Corrupt("a custody key is 32 bytes".into()))?;
        Ok(Some(Key32::new(bytes)))
    }

    /// Revokes `group`: its key is overwritten by a tombstone in both buckets. Revoking a revoked group succeeds.
    pub async fn revoke_custody(
        &self,
        lineage: LineageId,
        origin: [u8; 16],
        group: [u8; 16],
    ) -> Result<()> {
        self.home()
            .tombstone(&custody::path(&hex(&lineage.0), origin, group))
            .await
    }
}
