use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_store::ObjectRead;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{coord::Version, error::Result};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{ClosureOrigin, ClosurePage, DigestSet, LineageCensus, PageDigest, corrupt, retirement_prefix};
use crate::ledger::{bulk::DigestPages, erase_ledger::put_unit};

/// Passive access to immutable page evidence and its R106 digest sets.
pub struct RetirementPages<'a> {
    store: &'a UnitStore,
    domain: &'a str,
}

impl<'a> RetirementPages<'a> {
    pub fn new(store: &'a UnitStore, domain: &'a str) -> Self { Self { store, domain } }

    pub async fn write_census(&self, census: &LineageCensus) -> Result<PageDigest> {
        let bytes = encode(census)?;
        let digest = content_digest(b"lineage-census", &bytes);
        put_unit(self.store, self.census_key(census.founder(), digest)?, bytes).await?;
        Ok(digest)
    }

    pub async fn read_census(&self, founder: Uuid, digest: PageDigest) -> Result<LineageCensus> {
        let census: LineageCensus = self.read(self.census_key(founder, digest)?, b"lineage-census", digest).await?;
        census.validate()?;
        if census.founder() != founder {
            return Err(corrupt("The retirement census names another lineage"));
        }
        Ok(census)
    }

    pub async fn write_units(&self, origin: ClosureOrigin, through: Version, digests: &[PageDigest]) -> Result<DigestSet> {
        self.sets(origin, through).write(self.store, digests).await
    }

    pub async fn write_page(&self, page: &ClosurePage) -> Result<PageDigest> {
        Self::validate_page(page)?;
        let bytes = encode(page)?;
        let digest = content_digest(b"closure-page", &bytes);
        put_unit(self.store, self.page_key(page.origin, digest)?, bytes).await?;
        Ok(digest)
    }

    pub async fn read_page(&self, origin: ClosureOrigin, digest: PageDigest) -> Result<ClosurePage> {
        let page: ClosurePage = self.read(self.page_key(origin, digest)?, b"closure-page", digest).await?;
        Self::validate_page(&page)?;
        if origin != page.origin {
            return Err(corrupt("The closure page names another origin"));
        }
        Ok(page)
    }

    pub async fn contains(&self, page: &ClosurePage, unit: &PageDigest) -> Result<bool> {
        self.sets(page.origin, page.through).contains(self.store, page.units, unit).await
    }

    fn sets(&self, origin: ClosureOrigin, through: Version) -> DigestPages<'a> {
        DigestPages::for_retirement(self.domain, origin.issuer, origin.partition.0, through.0)
    }

    fn page_key(&self, origin: ClosureOrigin, digest: PageDigest) -> Result<ObjectKey> {
        let prefix = retirement_prefix(self.domain, origin.issuer)?;
        let partition = origin.partition.0;
        Ok(prefix.join(&ObjectKey::new(format!("{partition:08x}/pages/{}", hex(digest)))?)?)
    }

    fn census_key(&self, founder: Uuid, digest: PageDigest) -> Result<ObjectKey> {
        let prefix = retirement_prefix(self.domain, founder)?;
        Ok(prefix.join(&ObjectKey::new(format!("censuses/{}", hex(digest)))?)?)
    }

    async fn read<T: DeserializeOwned + Serialize>(&self, key: ObjectKey, kind: &[u8], digest: PageDigest) -> Result<T> {
        let bytes = self.store.read_object(&key, ObjectRead::Whole).await?;
        if content_digest(kind, &bytes) != digest {
            return Err(corrupt("Retirement evidence does not match its content address"));
        }
        let value: T = ciborium::from_reader(bytes.as_ref()).map_err(corrupt)?;
        if encode(&value)? != bytes {
            return Err(corrupt("Retirement evidence is not canonically encoded"));
        }
        Ok(value)
    }

    fn validate_page(page: &ClosurePage) -> Result<()> {
        if page.units.count == 0 || page.previous.is_some_and(|previous| previous >= page.through)
            || page.max_cut > page.through || page.min_mint.is_some_and(|mint| mint > page.max_cut)
        {
            return Err(corrupt("The closure page has invalid unit or version bounds"));
        }
        Ok(())
    }
}

pub(super) fn encode(value: &impl Serialize) -> Result<Bytes> {
    let mut bytes = Vec::new();
    ciborium::into_writer(value, &mut bytes).map_err(corrupt)?;
    Ok(Bytes::from(bytes))
}

fn content_digest(kind: &[u8], bytes: &[u8]) -> PageDigest {
    let mut hash = Sha256::new_with_prefix(b"rtdb/erase-retirement/v2\0");
    hash.update(kind);
    hash.update([0]);
    hash.update(bytes);
    hash.finalize().into()
}

fn hex(digest: PageDigest) -> String {
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}
