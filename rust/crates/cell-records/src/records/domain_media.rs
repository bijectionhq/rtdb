//! The match of a process's media with its pool's binding, and the one way to give a storage domain other media.
//!
//! A process and an operator that moves the media pass each other in opposite orders. The process advertises itself and then
//! reads the binding. The operator takes the binding away and then lists the processes. So the operator finds the process,
//! or the process finds its binding gone and stops.

use std::collections::BTreeSet;

use rtdb_blob::DeleteOutcome;
use rtdb_identity::issuer_records::PoolDomainRecord;
use rtdb_store::register::Tagged;
use rtdb_value::error::{Anomaly, Result};

use super::{ControlRecords, MemberCensusRequest, Pool};

impl ControlRecords {
    /// Refuses `rtdb.directory/pool-domain` unless `pool` is bound to exactly `opened`, the domain and media a process of
    /// it has opened or is about to open.
    pub async fn confirm_pool_domain(&self, pool: &Pool, opened: &PoolDomainRecord) -> Result<()> {
        match self.pool_domain(pool).await? {
            Some(bound) if bound == *opened => Ok(()),
            Some(bound) => Err(refused(format!("Pool {pool} serves {bound}, and this process names {opened}"))),
            None => Err(refused(format!("Pool {pool} has no storage domain binding"))),
        }
    }

    /// Gives a storage domain the media of `to` in place of those of `from`, for `pools`, which are all of its pools. The
    /// operator has stopped every process of them and copied each object and key under its own name before.
    ///
    /// Refuses while a process of one of the pools is advertised and not stated as ended, and binds the old media again
    /// then. A call that stopped halfway leaves pools without a binding, where no process starts, and the same call
    /// completes it.
    pub async fn move_domain_media(&self, pools: &BTreeSet<Pool>, from: &PoolDomainRecord, to: &PoolDomainRecord) -> Result<()> {
        if from.domain != to.domain {
            return Err(refused(format!("The media of {} cannot become those of {}", from.domain, to.domain)));
        }
        for pool in self.member_pools().await? {
            if !pools.contains(&pool) && self.pool_domain(&pool).await?.is_some_and(|bound| bound.domain == from.domain) {
                return Err(refused(format!("Pool {pool} serves {} too: name every pool of the domain", from.domain)));
            }
        }
        let bindings = self.pool_domains();
        let mut leaving = Vec::new();
        let mut unbound = Vec::new();
        for pool in pools {
            let key = PoolDomainRecord::key(pool.as_str())?;
            match bindings.read(&key).await? {
                Some(Tagged { value, .. }) if value == *to => {}
                Some(Tagged { value, tag }) if value == *from => leaving.push((pool, key, tag)),
                Some(Tagged { value, .. }) => return Err(refused(format!("Pool {pool} serves {value}, not {from}"))),
                None => unbound.push(pool),
            }
        }
        for (pool, key, tag) in leaving {
            match bindings.delete_tagged(&key, &tag).await? {
                DeleteOutcome::Deleted | DeleteOutcome::Missing => unbound.push(pool),
                DeleteOutcome::Conflict => return Err(refused(format!("The binding of pool {pool} changed meanwhile"))),
            }
        }
        for pool in &unbound {
            if let Err(running) = self.require_stopped(pool).await {
                for pool in &unbound { self.bind_pool_domain(pool, from).await?; }
                return Err(running);
            }
        }
        for pool in unbound { self.bind_pool_domain(pool, to).await?; }
        Ok(())
    }

    /// Refuses unless a complete list of `pool`'s processes shows none, or only those an operator stated as ended.
    async fn require_stopped(&self, pool: &Pool) -> Result<()> {
        let census = self.list_members(pool, MemberCensusRequest::Enumerate(Vec::new())).await?;
        if !census.coverage.is_complete() || !census.unresolved.is_empty() {
            return Err(Anomaly::from_code(crate::errors::MEMBERSHIP_LOG, format!("The processes of pool {pool} could not all be read")));
        }
        match census.members.iter().find(|member| member.evidence.is_none()) {
            None => Ok(()),
            Some(member) => Err(refused(format!(
                "Process {} of pool {pool} may still use the old media. Stop it, or state its end with settle_member", member.node,
            ))),
        }
    }
}

fn refused(detail: String) -> Anomaly { Anomaly::from_code(crate::errors::POOL_DOMAIN, detail) }

#[cfg(test)]
mod tests {
    use rtdb_store::register::{NodeId, RegisterStore};

    use super::*;
    use crate::records::{EndEvidence, MemberRecord, MemberRole};

    fn moved(domain: &str) -> PoolDomainRecord {
        let mut binding = PoolDomainRecord::in_memory(domain);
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
        let (pool, bound) = (Pool::new("p1"), PoolDomainRecord::in_memory("d1"));
        assert_eq!(records.confirm_pool_domain(&pool, &bound).await.unwrap_err().code, crate::errors::POOL_DOMAIN);
        records.bind_pool_domain(&pool, &bound).await.unwrap();
        records.confirm_pool_domain(&pool, &bound).await.unwrap();
        let other = |change: fn(&mut PoolDomainRecord)| { let mut other = bound.clone(); change(&mut other); other };
        for named in [
            other(|named| named.domain = rtdb_store::register::Domain::new("d2")),
            other(|named| named.media.objects = "empty".into()),
            other(|named| named.media.primary_keys = "empty".into()),
            other(|named| named.media.replica_keys = "empty".into()),
        ] {
            assert_eq!(records.confirm_pool_domain(&pool, &named).await.unwrap_err().code, crate::errors::POOL_DOMAIN, "{named}");
            assert_eq!(records.bind_pool_domain(&pool, &named).await.unwrap_err().code, crate::errors::POOL_DOMAIN, "{named}");
        }
        assert_eq!(records.pool_domain(&pool).await.unwrap(), Some(bound));
    }

    #[tokio::test]
    async fn a_domain_takes_other_media_only_as_a_whole_and_after_every_process_of_it_ended() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (from, to) = (PoolDomainRecord::in_memory("d1"), moved("d1"));
        let (one, two) = (Pool::new("p1"), Pool::new("p2"));
        for pool in [&one, &two] { records.bind_pool_domain(pool, &from).await.unwrap(); }
        let key = records.member_key(&one, &NodeId::new("n1")).unwrap();
        let lapsed = records.members().create(&key, &worker(None)).await.unwrap().applied().unwrap();

        let all = BTreeSet::from([one.clone(), two.clone()]);
        let omitted = records.move_domain_media(&BTreeSet::from([two.clone()]), &from, &to).await.unwrap_err();
        assert!(omitted.to_string().contains("name every pool"), "{omitted}");
        records.move_domain_media(&all, &from, &to).await.unwrap_err();
        for pool in [&one, &two] {
            assert_eq!(records.pool_domain(pool).await.unwrap().as_ref(), Some(&from), "a refused move leaves the old media bound");
        }

        let ended = EndEvidence::stated("its host was terminated".into(), "operator".into(), 1).unwrap();
        records.members().cas(&key, Some(&lapsed), &worker(Some(ended))).await.unwrap().applied().unwrap();
        records.move_domain_media(&all, &from, &to).await.unwrap();
        records.move_domain_media(&all, &from, &to).await.unwrap();
        for pool in [&one, &two] {
            records.confirm_pool_domain(pool, &to).await.unwrap();
            records.confirm_pool_domain(pool, &from).await.unwrap_err();
        }
        assert!(records.move_domain_media(&all, &to, &moved("d2")).await.is_err(), "a move of media keeps the domain");
    }

    #[tokio::test]
    async fn a_move_that_stopped_halfway_is_completed_by_the_same_call() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (from, to) = (PoolDomainRecord::in_memory("d1"), moved("d1"));
        let (done, unbound, old) = (Pool::new("p1"), Pool::new("p2"), Pool::new("p3"));
        records.bind_pool_domain(&done, &to).await.unwrap();
        records.bind_pool_domain(&old, &from).await.unwrap();
        let all = BTreeSet::from([done, unbound, old]);
        records.move_domain_media(&all, &from, &to).await.unwrap();
        for pool in &all { records.confirm_pool_domain(pool, &to).await.unwrap(); }
    }
}
