use std::sync::Arc;

use crate::{GenerationState, KeyRetirement, KeyService, names::KeyName};
use rtdb_reclaim::CondemnedSeries;
use rtdb_value::{coord::SpaceId, error::{Anomaly, Result}};
use uuid::Uuid;

/// One database's dense generation series in its domain's key service (Pass L §3.4, X13-g'').
///
/// Generation numbers are minted densely starting at 1 (`1, 2, 3, ...`) with no gaps so
/// [`Self::destroy_series`] can enumerate and destroy every generation of a disposed database by
/// point `state` reads alone, terminating at the first `GenerationState::Absent`.
///
/// Generation 1 ends the series. Its tombstone comes before the walk, and a mint succeeds only while generation 1 is
/// live after the new key exists, so the walk meets every generation a mint ever returned
/// (Lean `RTDB.Erase.Keys.no_returned_generation_outlives_its_series`).
#[derive(Clone)]
pub struct DatabaseKeys {
    service: Arc<dyn KeyService>,
    database: Uuid,
    domain: SpaceId,
}

impl DatabaseKeys {
    pub fn new(service: Arc<dyn KeyService>, database: Uuid, domain: SpaceId) -> Self {
        Self { service, database, domain }
    }

    pub fn service(&self) -> &Arc<dyn KeyService> {
        &self.service
    }

    pub fn database(&self) -> Uuid {
        self.database
    }

    pub fn domain(&self) -> SpaceId {
        self.domain
    }

    pub fn name(&self, generation: u64) -> KeyName {
        KeyName { space: self.domain, generation }
    }

    /// Mints generation `generation` densely: generation 1 is always first, and any `generation > 1`
    /// requires its immediate predecessor `generation - 1` not to be [`GenerationState::Absent`].
    ///
    /// Refuses once the series is destroyed. A mint that overlaps the destruction can leave its slot behind, but it
    /// refuses, so that key never wrapped anything.
    pub async fn create(&self, generation: u64) -> Result<()> {
        if generation == 0 {
            return Err(Anomaly::from_code(
                crate::errors::GENERATION_GAP,
                "Database key generations start at 1",
            ));
        }
        if generation > 1 {
            match self.service.state(self.name(generation - 1)).await? {
                GenerationState::Live => {}
                GenerationState::Absent => return Err(Anomaly::from_code(
                    crate::errors::GENERATION_GAP,
                    format!(
                        "Cannot create generation {generation} while predecessor {} is absent",
                        generation - 1
                    ),
                )),
                // Only the end of the series destroys a generation.
                GenerationState::Destroying | GenerationState::Destroyed => return Err(crate::KeyFailure::Destroyed.into()),
            }
        }
        self.service.create(self.name(generation)).await?;
        // The slot of generation 1 refuses its own creation once destroyed. A later slot is new and refuses nothing.
        if generation > 1 && self.service.state(self.name(1)).await? != GenerationState::Live {
            return Err(crate::KeyFailure::Destroyed.into());
        }
        Ok(())
    }

    /// Walks the dense series `1, 2, ...` to the first absent generation and mints it.
    #[cfg(test)]
    pub async fn create_next(&self) -> Result<u64> {
        let mut generation = 1u64;
        loop {
            match self.service.state(self.name(generation)).await? {
                GenerationState::Live | GenerationState::Destroying | GenerationState::Destroyed => {
                    generation = generation.checked_add(1).ok_or_else(|| {
                        Anomaly::from_code(
                            crate::errors::GENERATION_OVERFLOW,
                            "Database key generation counter exhausted",
                        )
                    })?;
                }
                GenerationState::Absent => {
                    if rtdb_effects::buggify!("keys::race_generation_mint") {
                        rtdb_effects::yield_now().await;
                    }
                    self.create(generation).await?;
                    return Ok(generation);
                }
            }
        }
    }

    /// Point state of `generation` in this database's series.
    pub async fn state(&self, generation: u64) -> Result<GenerationState> {
        self.service.state(self.name(generation)).await
    }

    /// Destroys this database's entire dense generation series `1, 2, ...` under `grant`
    /// (Pass L X13-g'').
    ///
    /// - Refuses unless `retirement` belongs to this `DatabaseKeys`'s key service and
    ///   `grant.space() == self.domain`.
    /// - Destroys generation 1 first, minted or not. A writer that lost the database but still opens can then mint
    ///   nothing.
    /// - Walks `generation = 1, 2, ...` via point `state` reads: destroys each `Live` generation
    ///   idempotently through `retirement`'s private undecorated destroy handle, skips
    ///   `Destroyed` generations, and stops at the first `Absent` generation.
    ///
    /// ```compile_fail
    /// use rtdb_keys::{KeyRetirement, database_keys::DatabaseKeys};
    /// use rtdb_value::coord::SpaceId;
    ///
    /// async fn destroy_with_only_a_space(keys: &DatabaseKeys, retirement: &KeyRetirement, space: SpaceId) {
    ///     keys.destroy_series(retirement, space).await.unwrap();
    /// }
    /// ```
    pub async fn destroy_series(
        &self,
        retirement: &KeyRetirement,
        grant: CondemnedSeries,
    ) -> Result<()> {
        self.destroy_series_in(retirement, grant.space()).await
    }

    async fn destroy_series_in(&self, retirement: &KeyRetirement, space: SpaceId) -> Result<()> {
        if !retirement.belongs_to(self.service.as_ref()) || space != self.domain {
            return Err(Anomaly::from_code(
                crate::errors::KEY_GRANT,
                "The destruction grant condemns another database's generation series",
            ));
        }
        if self.service.state(self.name(1)).await? != GenerationState::Destroyed {
            retirement.destroy_generation(self.name(1)).await?;
        }
        let mut generation = 1u64;
        loop {
            let name = self.name(generation);
            match self.service.state(name).await? {
                GenerationState::Live | GenerationState::Destroying => {
                    if rtdb_effects::buggify!("keys::delay_generation_retirement") {
                        rtdb_effects::yield_now().await;
                    }
                    retirement.destroy_generation(name).await?;
                }
                GenerationState::Destroyed => {}
                GenerationState::Absent => return Ok(()),
            }
            generation = generation.checked_add(1).ok_or_else(|| {
                Anomaly::from_code(
                    crate::errors::GENERATION_OVERFLOW,
                    "Database key generation counter exhausted",
                )
            })?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::LocalKeyService;
    use rtdb_effects::deterministic::{
        CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed,
        TraceOutcome,
    };

    #[tokio::test]
    async fn dense_minting_enforces_no_gaps_and_three_way_states() {
        let (service, _retirement) = LocalKeyService::new(rtdb_effects::system::entropy()).with_retirement();
        let domain = SpaceId([11; 32]);
        let keys = DatabaseKeys::new(service, Uuid::from_bytes([11; 16]), domain);

        assert_eq!(keys.state(1).await.unwrap(), GenerationState::Absent);
        assert_eq!(keys.create(0).await.unwrap_err().code.name, "rtdb.crypt/generation-gap");
        assert_eq!(keys.create(2).await.unwrap_err().code.name, "rtdb.crypt/generation-gap");

        assert_eq!(keys.create_next().await.unwrap(), 1);
        assert_eq!(keys.state(1).await.unwrap(), GenerationState::Live);
        assert_eq!(keys.create_next().await.unwrap(), 2);
        assert_eq!(keys.state(2).await.unwrap(), GenerationState::Live);
        assert_eq!(keys.state(3).await.unwrap(), GenerationState::Absent);
        keys.create(3).await.unwrap();
        assert_eq!(keys.state(3).await.unwrap(), GenerationState::Live);
    }

    #[tokio::test]
    async fn key_retirement_opens_only_with_a_gone_verdict_for_its_series_and_service() {
        let (service, retirement) = LocalKeyService::new(rtdb_effects::system::entropy()).with_retirement();
        let db21 = Uuid::from_bytes([21; 16]);
        let db22 = Uuid::from_bytes([22; 16]);
        let keys_a = DatabaseKeys::new(Arc::clone(&service) as Arc<dyn KeyService>, db21, SpaceId::catalog(db21.into()));
        let keys_b = DatabaseKeys::new(Arc::clone(&service) as Arc<dyn KeyService>, db22, SpaceId::catalog(db22.into()));

        keys_a.create_next().await.unwrap();
        keys_a.create_next().await.unwrap();
        keys_b.create_next().await.unwrap();

        // Wrong database grant is refused.
        assert_eq!(
            keys_a.destroy_series_in(&retirement, SpaceId::catalog(db22.into())).await.unwrap_err().code.name,
            "rtdb.store/key-grant"
        );
        assert_eq!(keys_a.state(1).await.unwrap(), GenerationState::Live);

        // Wrong service's retirement is refused.
        let (_, other_retirement) = LocalKeyService::new(rtdb_effects::system::entropy()).with_retirement();
        assert_eq!(
            keys_a.destroy_series_in(&other_retirement, SpaceId::catalog(db21.into())).await.unwrap_err().code.name,
            "rtdb.store/key-grant"
        );

        // Partial prefix already destroyed: retry skips Destroyed and finishes Live up to Absent.
        retirement.destroy_generation(keys_a.name(1)).await.unwrap();
        assert_eq!(keys_a.state(1).await.unwrap(), GenerationState::Destroyed);
        assert_eq!(keys_a.state(2).await.unwrap(), GenerationState::Live);

        keys_a.destroy_series_in(&retirement, SpaceId::catalog(db21.into())).await.unwrap();
        assert_eq!(keys_a.state(1).await.unwrap(), GenerationState::Destroyed);
        assert_eq!(keys_a.state(2).await.unwrap(), GenerationState::Destroyed);
        assert_eq!(keys_a.state(3).await.unwrap(), GenerationState::Absent);
        assert_eq!(keys_b.state(1).await.unwrap(), GenerationState::Live, "other database untouched");

        // Idempotent second call succeeds.
        keys_a.destroy_series_in(&retirement, SpaceId::catalog(db21.into())).await.unwrap();
    }

    #[tokio::test]
    async fn a_destroyed_series_mints_nothing_even_where_it_never_had_a_generation() {
        let (service, retirement) = LocalKeyService::new(rtdb_effects::system::entropy()).with_retirement();
        for minted in 0..3u8 {
            let db = Uuid::from_bytes([41 + minted; 16]);
            let keys = DatabaseKeys::new(Arc::clone(&service) as Arc<dyn KeyService>, db, SpaceId::catalog(db.into()));
            for _ in 0..minted { keys.create_next().await.unwrap(); }
            keys.destroy_series_in(&retirement, SpaceId::catalog(db.into())).await.unwrap();
            for generation in 1..=u64::from(minted).max(1) {
                assert_eq!(keys.state(generation).await.unwrap(), GenerationState::Destroyed);
            }
            assert_eq!(keys.create(1).await.unwrap_err().code.name, "rtdb.crypt/generation-destroyed");
            assert_eq!(keys.create_next().await.unwrap_err().code.name, "rtdb.crypt/generation-destroyed");
        }
    }

    #[test]
    fn key_retirement_accepts_a_separately_decorated_service() {
        let process = ProcessIdentity::new("disposer-1");
        let plan = FaultPlan::empty().with_call_rule(CallRule {
            process: Some(process.clone()),
            domain: "key-service".into(),
            operation: Some("wrap".into()),
            detail: None,
            occurrence: Occurrence::Every,
            fault: CallFault::Refuse(Anomaly::from_code(
                rtdb_value::error::Code::new("rtdb.test/key-wrap-fault", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable)),
                "injected wrap failure",
            )),
        });
        let det = DeterministicEffects::new(Seed(7), plan).unwrap();
        let consultation = det.consultation();

        det.block_on(async {
            let (raw, retirement) = LocalKeyService::new(rtdb_effects::system::entropy()).with_retirement();
            let decorated = Arc::new(crate::FaultyKeyService::new(raw.clone(), consultation, process));
            let db31 = Uuid::from_bytes([31; 16]);
            let keys = DatabaseKeys::new(decorated, db31, SpaceId::catalog(db31.into()));

            keys.create_next().await.unwrap();
            // Fault fires on the decorated service's wrap path.
            let err = keys.service().wrap(keys.name(1), &crate::random_key(keys.service().entropy()).unwrap(), b"log/frame")
                .await.unwrap_err();
            assert_eq!(err.code.name, "rtdb.test/key-wrap-fault");

            keys.destroy_series_in(&retirement, SpaceId::catalog(db31.into())).await.unwrap();
            assert_eq!(raw.state(keys.name(1)).await.unwrap(), GenerationState::Destroyed);
        });
        assert!(det.trace().iter().any(|entry| {
            entry.domain == "key-service"
                && entry.operation == "wrap"
                && entry.outcome == TraceOutcome::Refuse("rtdb.test/key-wrap-fault".into())
        }));
    }

}
