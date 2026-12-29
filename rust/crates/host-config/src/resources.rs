use std::sync::Arc;

use rtdb_cell_custody::second_key_bucket::SecondKeyBucket;
use rtdb_keys::keyrings::custody_error;
use rtdb_value::error::Result;

/// A key home that a node uses, and the state of its second bucket.
#[derive(Clone)]
pub struct NodeKeyHome {
    pub repairs: Arc<dyn rtdb_keys::custody::RepairStats>,
    pub second: Arc<SecondKeyBucket>,
}

/// The two key buckets of one key home, which opens when it is first used.
#[derive(Clone)]
struct KeyBuckets<H> {
    effects: rtdb_effects::Effects,
    domain: rtdb_domain::storage_domain::StorageDomain,
    home: Arc<tokio::sync::OnceCell<H>>,
    primary: Arc<dyn bijection_object_store::Bucket>,
    secondary: Arc<SecondKeyBucket>,
    medium: rtdb_keys::keyrings::HomeMedium,
}

impl<H> KeyBuckets<H> {
    fn new(
        domain: rtdb_domain::storage_domain::StorageDomain,
        primary: Arc<dyn bijection_object_store::Bucket>,
        secondary: Arc<dyn bijection_object_store::Bucket>,
        medium: rtdb_keys::keyrings::HomeMedium,
        effects: &rtdb_effects::Effects,
    ) -> Self {
        let secondary = Arc::new(SecondKeyBucket::new(secondary, Arc::clone(effects.monotonic())));
        Self { effects: effects.clone(), domain, home: Arc::default(), primary, secondary, medium }
    }

    /// Every service of the key home reaches the second bucket through here, so each of their requests is seen.
    fn secondary(&self) -> Arc<dyn bijection_object_store::Bucket> {
        Arc::clone(&self.secondary) as Arc<dyn bijection_object_store::Bucket>
    }
}

impl KeyBuckets<Arc<rtdb_keys::keyrings::PublicationKeyHome>> {
    async fn home(&self) -> Result<&Arc<rtdb_keys::keyrings::PublicationKeyHome>> {
        self.home.get_or_try_init(|| async {
            rtdb_keys::keyrings::PublicationKeyHome::open_on(
                self.domain.as_str(), Arc::clone(&self.primary), self.secondary(), &self.medium, rtdb_keys::keyrings::key_runtime(&self.effects),
            )
                .await.map(Arc::new).map_err(|error| custody_error("domain key home", error))
        }).await
    }

    /// The home with what this process sees of its second bucket.
    async fn node_home(&self) -> Result<NodeKeyHome> {
        Ok(NodeKeyHome { repairs: self.home().await?.storage().clone(), second: Arc::clone(&self.secondary) })
    }
}

/// A storage domain's key home: its two key buckets and its KMS. Every key-home service of RTDB in the domain (lineage keys,
/// due signing keys, session-state keys) opens over the same media.
/// `rtdb-deploy` opens a real key home; memory media hold a memory one.
#[derive(Clone)]
pub struct KeyHomeMedia {
    buckets: KeyBuckets<Arc<rtdb_keys::keyrings::PublicationKeyHome>>,
    kms: Arc<rtdb_keys::custody::DomainKey>,
}

impl KeyHomeMedia {
    /// The key home of `domain` over its two key buckets, what `medium` says of them, and its KMS.
    pub fn new(
        domain: rtdb_domain::storage_domain::StorageDomain,
        primary: Arc<dyn bijection_object_store::Bucket>,
        secondary: Arc<dyn bijection_object_store::Bucket>,
        medium: rtdb_keys::keyrings::HomeMedium,
        kms: Arc<rtdb_keys::custody::DomainKey>,
        effects: &rtdb_effects::Effects,
    ) -> Self {
        Self { buckets: KeyBuckets::new(domain, primary, secondary, medium, effects), kms }
    }

    /// The storage domain this key home keeps the keys of.
    pub fn domain(&self) -> &rtdb_domain::storage_domain::StorageDomain { &self.buckets.domain }

    /// The key home of a node, with what this process sees of its second bucket.
    pub async fn node_home(&self) -> Result<NodeKeyHome> { self.buckets.node_home().await }

    /// The due-ticket signing keys of `cell`'s `pool`, kept in this key home.
    pub fn due_signing_keys(&self, cell: &str, pool: &str) -> Result<rtdb_cell_custody::due_signing::DueSigningCustody> {
        let domain = rtdb_domain::names::DomainName::try_from(self.domain().as_str().to_owned())?;
        let cell = rtdb_domain::names::CellName::try_from(cell.to_owned())?;
        let pool = rtdb_domain::names::PoolName::try_from(pool.to_owned())?;
        let keys = rtdb_keys::pool_keys::PoolKeys::new(
            &rtdb_keys::pool_keys::POOL_SIGNER,
            &domain, &cell, &pool, Arc::clone(&self.buckets.primary), self.buckets.secondary(), self.kms.clone(),
            rtdb_keys::keyrings::key_runtime(&self.buckets.effects),
        );
        Ok(rtdb_cell_custody::due_signing::DueSigningCustody::new(keys))
    }

    /// The session-state keys of `cell`'s `pool`, kept in this key home.
    pub fn session_state_keys(&self, cell: &str, pool: &str) -> Result<rtdb_keys::session_state::SessionStateKeys> {
        let domain = rtdb_domain::names::DomainName::try_from(self.domain().as_str().to_owned())?;
        let cell = rtdb_domain::names::CellName::try_from(cell.to_owned())?;
        let pool = rtdb_domain::names::PoolName::try_from(pool.to_owned())?;
        Ok(rtdb_keys::session_state::SessionStateKeys::new(
            &domain, &cell, &pool, Arc::clone(&self.buckets.primary), self.buckets.secondary(), self.kms.clone(),
            rtdb_keys::keyrings::key_runtime(&self.buckets.effects),
        ))
    }

    /// The keyrings of `scope`'s pool: each database's lineage secret, wrapped under the pool's KEK in this key home.
    pub async fn keyrings(&self, scope: &rtdb_identity_records::PoolAddress) -> Result<Arc<rtdb_keys::keyrings::UnitKeyrings>> {
        let clock = rtdb_keys::keyrings::key_lease_time(&rtdb_keys::keyrings::key_runtime(&self.buckets.effects));
        let lineages = rtdb_keys::pool_lineage::PoolLineageKms::open(
            Arc::clone(self.buckets.home().await?), scope.to_string(), self.kms.clone(), Arc::clone(&clock),
        ).map_err(|error| custody_error(scope.to_string(), error))?;
        Ok(Arc::new(rtdb_keys::keyrings::UnitKeyrings::with_clock(lineages, clock)))
    }
}
