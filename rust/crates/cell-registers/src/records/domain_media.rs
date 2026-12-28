//! The media of a storage domain: one record for the whole domain, the check a process makes against it, and the one way to
//! give the domain other media.
//!
//! A process and an operator that moves the media pass each other in opposite orders. The process advertises itself and then
//! reads the media. The operator takes the media's record away and then lists the pools and their processes. So the operator
//! finds the process, or the process finds the record gone and stops.

#[path = "domain_media_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod domain_media_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod domain_media_w45_step;
use domain_media_step as step;
use domain_media_w45_step::{MoveStep, move_step};

use bijection_effects::Monotonic;
use rtdb_blob::DeleteOutcome;
use rtdb_identity_records::issuer_records::{MediaNames, PoolDomainRecord, StorageBinding};
use rtdb_store::{removable_family, register::{Domain, RemovableRegister}};
use rtdb_value::error::{Anomaly, Result};

use super::{ControlRecords, MemberCensusRequest, Pool, bind_once};

impl ControlRecords {
    fn domain_medias(&self) -> RemovableRegister<MediaNames> { self.store.removable(removable_family!(MediaNames::FAMILY)) }

    /// The media of a storage domain, or `None` where no pool was ever bound to it or a move of its media is not complete.
    pub async fn domain_media(&self, domain: &Domain) -> Result<Option<MediaNames>> {
        Ok(self.domain_medias().read(&MediaNames::key(domain)?).await?.map(|tagged| tagged.value))
    }

    /// Refuses `rtdb.directory/pool-domain` unless `pool` serves exactly the domain of `opened` and that domain has its
    /// media, which a process of the pool has opened or is about to open.
    pub async fn confirm_pool_domain(&self, pool: &Pool, opened: &StorageBinding) -> Result<()> {
        let bound = self.pool_domain(pool).await?.map(|record| (record.domain == opened.domain, record));
        match step::confirmation(bound) {
            Ok(()) => {}
            Err(Some(bound)) => return Err(refused(format!("Pool {pool} serves {bound}, and this process names {opened}"))),
            Err(None) => return Err(refused(format!("Pool {pool} has no storage domain binding"))),
        }
        let media = self.domain_media(&opened.domain).await?.map(|names| (names == opened.media, names));
        match step::confirmation(media) {
            Ok(()) => Ok(()),
            Err(Some(media)) => Err(refused(format!("Storage domain {} has {media}, and this process names {}", opened.domain, opened.media))),
            Err(None) => Err(refused(format!("Storage domain {} has no media: a move of them is not complete", opened.domain))),
        }
    }

    /// Binds `pool` to a storage domain, whose first pool also binds its media. A bound pool keeps its domain, and only
    /// [`Self::move_domain_media`] gives a domain other media.
    pub async fn bind_pool_domain(&self, pool: &Pool, binding: &StorageBinding) -> Result<()> {
        let record = PoolDomainRecord { domain: binding.domain.clone() };
        let bound = self.pool_domain(pool).await?.map(|bound| (bound == record, bound));
        step::binding(bound).map_err(|other| other_domain(pool, &other, &record))?;
        if self.domain_media(&binding.domain).await?.is_none() {
            let pools = self.bound_pools(&binding.domain).await?;
            if let Err(pools) = step::initial_media(pools) {
                return Err(refused(format!(
                    "Storage domain {} has no media although it has the pools {}: complete the move of its media first",
                    binding.domain, named(&pools),
                )));
            }
        }
        self.bind_media(binding).await?;
        bind_once(&self.pool_domains(), &PoolDomainRecord::key(pool.as_str())?, &record, |bound| other_domain(pool, bound, &record)).await
    }

    async fn bind_media(&self, binding: &StorageBinding) -> Result<()> {
        let StorageBinding { domain, media } = binding;
        bind_once(&self.domain_medias(), &MediaNames::key(domain)?, media, |bound| {
            refused(format!("Storage domain {domain} has {bound}, not {media}"))
        }).await
    }

    /// Takes the record of the media of `from` away, and answers whether the domain has the media of `to` already.
    /// A record that could not be deleted is bound again, and the move is refused.
    async fn release_media(&self, from: &StorageBinding, to: &StorageBinding) -> Result<bool> {
        let domain = &from.domain;
        let medias = self.domain_medias();
        let held = medias.read(&MediaNames::key(domain)?).await?;
        match move_step(held.map(|held| (held.value == to.media, held.value == from.media, held))) {
            MoveStep::Complete => Ok(true),
            MoveStep::Resume => Ok(false),
            MoveStep::Refuse(held) => Err(refused(format!("Storage domain {domain} has {}, not {}", held.value, from.media))),
            MoveStep::Release(held) => {
                let Some(reason) = kept_media(medias.delete_tagged(&held.tag).await) else { return Ok(false) };
                self.bind_media(from).await?;
                Err(refused(format!("Storage domain {domain} keeps {}, whose record could not be deleted: {reason}", from.media)))
            }
        }
    }

    /// Gives a storage domain the media of `to` in place of those of `from`. The operator has stopped every process of every
    /// pool of the domain and copied each object and key under its own name before.
    ///
    /// Refuses while a process of a pool that is bound to the domain is advertised and not stated as ended, and the domain
    /// keeps the media of `from` then. A call that stopped halfway leaves the domain without media, where no process
    /// starts, and the same call completes it. The one record holds for all pools, so no two of them have different media.
    pub async fn move_domain_media(&self, from: &StorageBinding, to: &StorageBinding, clock: &dyn Monotonic) -> Result<()> {
        let domain = &from.domain;
        if *domain != to.domain {
            return Err(refused(format!("The media of {domain} cannot become those of {}", to.domain)));
        }
        if self.release_media(from, to).await? { return Ok(()); }
        for pool in self.bound_pools(domain).await? {
            if let Err(running) = self.require_stopped(&pool, clock).await {
                self.bind_media(from).await?;
                return Err(running);
            }
        }
        self.bind_media(to).await
    }

    /// Every pool that is bound to `domain`, whether a process of it ever joined or not.
    async fn bound_pools(&self, domain: &Domain) -> Result<Vec<Pool>> {
        let mut pools = Vec::new();
        for key in self.store.list_all("rtdb/pool/").await? {
            let Some(pool) = listed_pool(key.as_str())? else { continue };
            if step::belongs(self.pool_domain(&pool).await?.map(|bound| bound.domain == *domain)) { pools.push(pool); }
        }
        Ok(pools)
    }

    /// Refuses unless a complete list of `pool`'s processes shows none, or only those an operator stated as ended.
    async fn require_stopped(&self, pool: &Pool, clock: &dyn Monotonic) -> Result<()> {
        let census = self.list_members(pool, MemberCensusRequest::Enumerate(Vec::new()), clock).await?;
        let Some(members) = step::readable_members(census.coverage.is_complete(), census.unresolved.len(), &census.members) else {
            return Err(Anomaly::from_code(crate::errors::MEMBERSHIP_LOG, format!("The processes of pool {pool} could not all be read")));
        };
        let running = members.iter().find_map(|member| step::still_running(&member.evidence, &member.node));
        match running {
            None => Ok(()),
            Some(node) => Err(refused(format!(
                "Process {} of pool {pool} may still use the old media. Stop it, or state its end with settle_member", node,
            ))),
        }
    }
}

/// Why a deletion may have left the record of the old media in place, or `None` once it is gone.
fn kept_media(deleted: Result<DeleteOutcome>) -> Option<String> {
    match deleted {
        Ok(DeleteOutcome::Deleted | DeleteOutcome::Missing) => None,
        Ok(DeleteOutcome::Conflict) => Some("it changed meanwhile".to_owned()),
        // The answer may be lost and the record gone all the same, so the caller binds it again.
        Err(error) => Some(format!("on AWS that needs allow_domain_rebind: {error}")),
    }
}

fn listed_pool(key: &str) -> Result<Option<Pool>> {
    let Some(rest) = key.strip_prefix("rtdb/pool/") else { return Ok(None) };
    let Some(end) = step::pool_end(rest.as_bytes()) else { return Ok(None) };
    // ASCII '/' always starts at a UTF-8 character boundary.
    let Some(name) = rest.get(..end) else { return Ok(None) };
    let canonical = PoolDomainRecord::key(name)?;
    Ok(step::listed(canonical.as_str() == key, name).map(Pool::new))
}

fn named(pools: &[Pool]) -> String {
    pools.iter().map(Pool::as_str).collect::<Vec<_>>().join(", ")
}

fn other_domain(pool: &Pool, bound: &PoolDomainRecord, named: &PoolDomainRecord) -> Anomaly {
    refused(format!("Pool {pool} serves {bound}, not {named}"))
}

fn refused(detail: String) -> Anomaly { Anomaly::from_code(crate::errors::POOL_DOMAIN, detail) }

#[cfg(test)]
mod tests {
    use rtdb_store::register::{NodeId, RegisterStore};

    use super::*;
    use crate::records::{EndEvidence, MemberRecord, MemberRole};

    #[test]
    fn a_first_binding_can_fill_only_an_unused_domain() {
        assert_eq!(step::confirmation::<u8>(None), Err(None));
        assert_eq!(step::binding::<u8>(None), Ok(()));
        assert_eq!(step::binding(Some((true, 2))), Ok(()));
        assert_eq!(step::binding(Some((false, 2))), Err(2));
        assert_eq!(step::initial_media::<u8>(vec![]), Ok(()));
        assert_eq!(step::initial_media(vec![4]), Err(vec![4]));
        assert_eq!(step::initial_media(vec![4, 9]), Err(vec![4, 9]));
    }

    fn moved(domain: &str) -> StorageBinding {
        let mut binding = StorageBinding::in_memory(domain);
        binding.media.objects = "s3://copied".into();
        binding
    }

    fn worker(evidence: Option<EndEvidence>) -> MemberRecord {
        MemberRecord {
            node: NodeId::new("n1"), instance: uuid::Uuid::from_u128(7), revision: None, zone: "z1".into(),
            role: MemberRole::Worker {
                addr: "[fd00::7]:3001".into(), serves_cache: false, cache: None, schemas: Default::default(), draining: false,
            },
            expires_at_millis: 0, utilization: 0.0, writer_append_capacity: None, placement_load: None, evidence,
        }
    }

    #[tokio::test]
    async fn a_process_whose_document_names_other_media_is_refused() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (pool, bound) = (Pool::new("p1"), StorageBinding::in_memory("d1"));
        assert_eq!(records.confirm_pool_domain(&pool, &bound).await.unwrap_err().code, crate::errors::POOL_DOMAIN);
        records.bind_pool_domain(&pool, &bound).await.unwrap();
        records.bind_pool_domain(&pool, &bound).await.unwrap();
        records.confirm_pool_domain(&pool, &bound).await.unwrap();
        let other = |change: fn(&mut StorageBinding)| { let mut other = bound.clone(); change(&mut other); other };
        for named in [
            other(|named| named.domain = Domain::new("d2")),
            other(|named| named.media.objects = "empty".into()),
            other(|named| named.media.primary_keys = "empty".into()),
            other(|named| named.media.replica_keys = "empty".into()),
            other(|named| named.media.log_registers = "empty".into()),
            other(|named| named.media.log_primary_keys = "empty".into()),
            other(|named| named.media.log_replica_keys = "empty".into()),
        ] {
            assert_eq!(records.confirm_pool_domain(&pool, &named).await.unwrap_err().code, crate::errors::POOL_DOMAIN, "{named}");
            assert_eq!(records.bind_pool_domain(&pool, &named).await.unwrap_err().code, crate::errors::POOL_DOMAIN, "{named}");
        }
        assert_eq!(records.domain_media(&Domain::new("d2")).await.unwrap(), None, "a refused binding leaves nothing");
        assert_eq!(records.pool_domain(&pool).await.unwrap(), Some(PoolDomainRecord { domain: bound.domain.clone() }));
        assert_eq!(records.domain_media(&bound.domain).await.unwrap(), Some(bound.media));
    }

    #[tokio::test]
    async fn no_second_pool_gives_a_domain_other_media() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (bound, two) = (StorageBinding::in_memory("d1"), Pool::new("p2"));
        records.bind_pool_domain(&Pool::new("p1"), &bound).await.unwrap();
        let refused = records.bind_pool_domain(&two, &moved("d1")).await.unwrap_err().to_string();
        assert!(refused.contains("s3://copied") && refused.contains(&bound.media.objects), "a refusal shows both names: {refused}");
        assert_eq!(records.pool_domain(&two).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_domain_takes_other_media_only_after_every_process_of_every_pool_of_it_ended() {
        let clock = rtdb_effects::system::monotonic();
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (from, to) = (StorageBinding::in_memory("d1"), moved("d1"));
        // No process of the first pool ever joined, and the last pool has another domain.
        let (one, two, three) = (Pool::new("p1"), Pool::new("p2"), Pool::new("p3"));
        for pool in [&one, &two] { records.bind_pool_domain(pool, &from).await.unwrap(); }
        records.bind_pool_domain(&three, &StorageBinding::in_memory("d3")).await.unwrap();
        for pool in [&two, &three] {
            let key = records.member_key(pool, &NodeId::new("n1")).unwrap();
            records.members().create(&key, &worker(None)).await.unwrap().applied().unwrap();
        }

        records.move_domain_media(&from, &to, clock.as_ref()).await.unwrap_err();
        for pool in [&one, &two] { records.confirm_pool_domain(pool, &from).await.unwrap(); }

        let key = records.member_key(&two, &NodeId::new("n1")).unwrap();
        let lapsed = records.members().read(&key).await.unwrap().unwrap().tag;
        let ended = EndEvidence::stated("its host was terminated".into(), "operator".into(), 1).unwrap();
        records.members().cas(rtdb_store::register::Expected::held(&lapsed), &worker(Some(ended))).await.unwrap().applied().unwrap();
        records.move_domain_media(&from, &to, clock.as_ref()).await.unwrap();
        records.move_domain_media(&from, &to, clock.as_ref()).await.unwrap();
        for pool in [&one, &two] {
            records.confirm_pool_domain(pool, &to).await.unwrap();
            records.confirm_pool_domain(pool, &from).await.unwrap_err();
        }
        assert!(records.move_domain_media(&to, &moved("d2"), clock.as_ref()).await.is_err(), "a move of media keeps the domain");
        records.move_domain_media(&from, &StorageBinding { media: StorageBinding::in_memory("other").media, ..from.clone() }, clock.as_ref()).await.unwrap_err();
        records.confirm_pool_domain(&one, &to).await.unwrap();
    }

    #[tokio::test]
    async fn a_domain_whose_move_stopped_halfway_opens_nothing_until_the_same_call_completes() {
        let clock = rtdb_effects::system::monotonic();
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (from, to) = (StorageBinding::in_memory("d1"), moved("d1"));
        let (one, late) = (Pool::new("p1"), Pool::new("p2"));
        records.bind_pool_domain(&one, &from).await.unwrap();
        let key = MediaNames::key(&from.domain).unwrap();
        let tag = records.domain_medias().read(&key).await.unwrap().unwrap().tag;
        records.domain_medias().delete_tagged(&tag).await.unwrap();
        for named in [&from, &to] {
            records.confirm_pool_domain(&one, named).await.unwrap_err();
            records.bind_pool_domain(&late, named).await.unwrap_err();
        }
        records.move_domain_media(&from, &to, clock.as_ref()).await.unwrap();
        records.confirm_pool_domain(&one, &to).await.unwrap();
        records.bind_pool_domain(&late, &to).await.unwrap();
    }
}
