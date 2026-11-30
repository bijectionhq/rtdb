use std::{sync::Arc, time::Duration};

use rtdb_directory::{DeploymentRecord, Directory, MemberRecord, StorageNamespaces, now_ms};
use rtdb_node::JOURNAL_CHECKPOINT_RECORDS;
use rtdb_stream_journal::{Journal, Lsn};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio_util::sync::CancellationToken;

use super::CellApplication;
use crate::control::{self, ControlKey, ParkedApplication, Request, Response};

const INTERVAL: Duration = Duration::from_secs(10);
const PROBES_PER_PASS: usize = 64;
const MAINTENANCE_TIMEOUT: Duration = Duration::from_secs(30);

impl CellApplication {
    pub(crate) async fn reap(
        &self, directory: Arc<dyn Directory>, control: ControlKey, cancellation: CancellationToken,
    ) -> Result<()> {
        let namespaces = self.storage_namespaces().await?;
        let mut next = 0;
        let mut interval = tokio::time::interval(INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return Ok(()),
                _ = interval.tick() => (),
            }
            match cancellation.run_until_cancelled(self.maintenance_pass(directory.as_ref(), namespaces, &control, &mut next)).await {
                Some(Err(error)) => tracing::warn!(code = %error.code, "Application maintenance pass deferred"),
                Some(Ok(())) => (),
                None => return Ok(()),
            }
        }
    }

    async fn maintenance_pass(
        &self, directory: &dyn Directory, namespaces: StorageNamespaces, control: &ControlKey, next: &mut usize,
    ) -> Result<()> {
        let now = now_ms();
        let mut parked: Vec<_> = directory.deployments().await?.into_iter()
            .filter(|record| record.storage_namespaces == Some(namespaces) && ParkedApplication::eligible(record, now))
            .collect();
        if parked.is_empty() { return Ok(()); }
        parked.sort_by(|a, b| a.id.cmp(&b.id));
        let members = directory.members().await?;
        let start = *next % parked.len();
        let count = parked.len().min(PROBES_PER_PASS);
        for record in parked.iter().cycle().skip(start).take(count) {
            let Some(node) = maintenance_node(record, &members, now_ms()) else { continue; };
            if let Err(error) = self.checkpoint_parked(record, node, control).await {
                tracing::warn!(database = record.name, code = %error.code, "Parked application checkpoint deferred");
            }
        }
        *next = (start + count) % parked.len();
        Ok(())
    }

    async fn checkpoint_parked(
        &self, record: &DeploymentRecord, node: &str, control: &ControlKey,
    ) -> Result<()> {
        let status = self.authority.status(&record.name).await?;
        if status.grants_closed { return Ok(()); }
        let incarnation = status.binding.incarnation;
        let Some(stream) = self.root.lookup(&rtdb_server::multi::root_stream::BindingKey::Incarnation { incarnation }).await?
        else { return Ok(()); };
        let head = self.journal.head(stream).await.map_err(journal_error)?;
        if head.0 < JOURNAL_CHECKPOINT_RECORDS { return Ok(()); }
        let page = self.journal.read(stream, head, 1, Duration::ZERO).await.map_err(journal_error)?;
        if !checkpoint_due(page.head, page.floor) { return Ok(()); }
        let Some(placement) = ParkedApplication::observe(record, now_ms(), incarnation) else { return Ok(()); };
        let request = Request::MaintainApplication { name: record.name.clone(), parked: Some(placement) };
        match control::call(node, &request, MAINTENANCE_TIMEOUT, control).await? {
            Response::ApplicationMaintained { .. } => Ok(()),
            Response::Refused { code, message } => Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
            _ => Err(Anomaly::incorrect("rtdb.multi/application-maintenance", "The node did not acknowledge application maintenance")),
        }
    }
}

fn checkpoint_due(head: Lsn, floor: Lsn) -> bool {
    head.0.checked_sub(floor.0).is_some_and(|distance| distance >= JOURNAL_CHECKPOINT_RECORDS - 1)
}

fn journal_error(error: rtdb_stream_journal::JournalError) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/application-journal", error.to_string())
}

fn maintenance_node<'a>(record: &DeploymentRecord, members: &'a [MemberRecord], now: i64) -> Option<&'a str> {
    let candidates: Vec<_> = members.iter().filter(|member| {
        member.storage_namespaces == record.storage_namespaces
            && member.control_address.is_some() && record.may_place_on(member, now)
    }).collect();
    let member = rtdb_affinity::rank(&record.storage_identity(), &candidates, |member| member.id.as_str())
        .into_iter().copied().next()?;
    member.control_address.as_deref()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_work_requires_a_full_retained_suffix() {
        let floor = Lsn(7_000);
        assert!(!checkpoint_due(Lsn(floor.0 - 1), floor));
        assert!(!checkpoint_due(Lsn(floor.0 + JOURNAL_CHECKPOINT_RECORDS - 2), floor));
        assert!(checkpoint_due(Lsn(floor.0 + JOURNAL_CHECKPOINT_RECORDS - 1), floor));
        assert!(!checkpoint_due(Lsn(u64::MAX), Lsn(u64::MAX)));
    }

    #[test]
    fn maintenance_observation_excludes_assigned_and_moving_deployments() {
        let mut record = DeploymentRecord::new("example", "organization", Vec::new(), 0);
        let application = uuid::Uuid::new_v4();
        let parked = ParkedApplication::observe(&record, 0, application).unwrap();
        assert!(parked.matches(&record, 0));
        record.version += 1;
        assert!(!parked.matches(&record, 0));
        let node = rtdb_directory::MemberId("worker".into());
        record.holder = Some(node.clone());
        assert!(ParkedApplication::observe(&record, 0, application).is_none());
        record.holder = None;
        record.placement_move = Some(rtdb_directory::PlacementMove {
            target: node, request: uuid::Uuid::new_v4(), expires_at_ms: 50,
        });
        assert!(ParkedApplication::observe(&record, 0, application).is_none());
        assert!(ParkedApplication::observe(&record, 50, application).is_some());
    }
}
