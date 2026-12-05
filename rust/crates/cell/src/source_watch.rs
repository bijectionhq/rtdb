use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use futures::{StreamExt, stream};
use logkeeper_contract::{Head, Refusal};

use rtdb_identity::Clock as _;
use rtdb_log::PoolLog;
use rtdb_store::directory::{Cell, Db, Pool, registers::source_watch::{SOURCE_WATCH_SHARDS, SourceStream, SourceWait, SourceWatchIndex, index_key}};
use crate::registers::{Registers, member::MemberKey, due::{DueKind, DueMarker}};
use rtdb_tx::external_source::{SourceFactories, SourceWatch, unknown_source_kind};
use {rtdb_value::error::{Anomaly, Result}, rtdb_budget::runtime::HostClock, rtdb_format::source::{SourceBinding, SourceCursor}};
use sha2::{Digest, Sha256};
use tokio::{sync::Semaphore, task::JoinHandle};
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::membership::Membership;

const SAMPLE_EVERY: Duration = Duration::from_secs(5);
const WAKE_PAGE: usize = 128;
const WAKE_CONCURRENCY: usize = 16;
pub(crate) const EPOCH: &str = "source-epoch:";

pub async fn subscribe(
    registers: &Registers, pool: &Pool, kinds: &SourceFactories, db: Db, epoch: u64,
    binding: &SourceBinding, cursor: Option<&SourceCursor>,
) -> Result<()> {
    let kind = kinds.get(&binding.kind).ok_or_else(|| unknown_source_kind(&binding.kind))?;
    let upstream = kind.watch_key(binding)?;
    let mut digest = Sha256::new();
    for component in [&binding.kind[..], binding.credential.key_home_name(), &upstream] {
        digest.update((component.len() as u64).to_be_bytes());
        digest.update(component.as_bytes());
    }
    let stream = hex_digest(&digest.finalize());
    let cursor = kind.watch_cursor(cursor)?;
    registers.shared().source_watches().subscribe(pool, &stream, binding, db, epoch, cursor).await
}

fn hex_digest(bytes: &[u8]) -> String { bytes.iter().take(20).map(|byte| format!("{byte:02x}")).collect() }

pub(crate) async fn run(
    registers: Registers, cell: Cell, pool: Pool, member: MemberKey, kinds: SourceFactories, clock: &dyn HostClock,
    log: &PoolLog, membership: &Membership, cancellation: CancellationToken,
) {
    let mut indexes: [Option<SourceWatchIndex>; SOURCE_WATCH_SHARDS as usize] = std::array::from_fn(|_| None);
    let mut owned = BTreeMap::<SourceStream, (DropGuard, JoinHandle<()>)>::new();
    let wakes = Arc::new(Semaphore::new(WAKE_CONCURRENCY));
    loop {
        let ownership = async {
            let mut visible = BTreeSet::new();
            let snapshot = membership.pool(&pool);
            let now = clock.unix_millis();
            let shared = registers.shared();
            let watches = shared.source_watches();
            for (shard, index) in (0..SOURCE_WATCH_SHARDS).zip(&mut indexes) {
                if !snapshot.as_ref().is_some_and(|snapshot| snapshot.ranks_first(&member.node, &index_key(&pool, shard), now)) {
                    *index = None;
                    continue;
                }
                match watches.refresh_index(&pool, shard, index).await {
                    Ok(()) => visible.extend(index.iter().flat_map(SourceWatchIndex::streams)),
                    Err(error) => tracing::warn!(code = %error.code, shard, "Could not read the source watch index"),
                }
            }
            visible
        };
        let visible = tokio::select! {
            _ = cancellation.cancelled() => return,
            visible = ownership => visible,
        };
        owned.retain(|stream, (_, task)| visible.contains(stream) && !task.is_finished());
        for stream in visible {
            owned.entry(stream.clone()).or_insert_with(|| {
                let cancel = cancellation.child_token();
                let task = tokio::spawn(run_stream(
                    registers.clone(), cell.clone(), pool.clone(), stream, kinds.clone(), log.clone(), wakes.clone(), cancel.clone(),
                ));
                (cancel.drop_guard(), task)
            });
        }
        tokio::select! {
            _ = cancellation.cancelled() => return,
            _ = tokio::time::sleep(SAMPLE_EVERY) => {}
        }
    }
}

fn group_id(cell: &Cell, pool: &Pool, stream: &str) -> String {
    let digest = Sha256::digest(format!("{cell}/{pool}/{stream}").as_bytes());
    format!("rtdb_{}", hex_digest(&digest))
}

async fn run_stream(
    registers: Registers, cell: Cell, pool: Pool, stream: SourceStream, kinds: SourceFactories,
    log: PoolLog, wakes: Arc<Semaphore>, cancellation: CancellationToken,
) {
    let group = group_id(&cell, &pool, stream.name());
    let mut watcher: Option<Box<dyn SourceWatch>> = None;
    loop {
        let sample = async {
            let shared = registers.shared();
            let watches = shared.source_watches();
            loop {
                let Some(sample) = watches.sample::<SourceBinding>(&pool, &stream).await? else { return Ok::<_, Anomaly>(false); };
                if sample.first.cursor < sample.observed {
                    queue_ready(&registers, &pool, &stream, sample.observed, &wakes).await?;
                    continue;
                }
                if departed(&log, &sample.first).await {
                    watches.clear(sample.first).await?;
                    continue;
                }
                if watcher.is_none() {
                    let kind = kinds.get(&sample.binding.kind).ok_or_else(|| unknown_source_kind(&sample.binding.kind))?;
                    watcher = Some(kind.watch(&sample.binding, &group).await?);
                    continue;
                }
                let watcher = watcher.as_mut().expect("the upstream source observer is open");
                let offset = watcher.sample(sample.observed).await?;
                let Some(observed) = watches.advance::<SourceBinding>(&pool, &stream, offset).await? else { return Ok(false); };
                watcher.acknowledge(observed).await?;
                if observed > sample.observed {
                    queue_ready(&registers, &pool, &stream, observed, &wakes).await?;
                }
                return Ok(true);
            }
        };
        let result = tokio::select! {
            _ = cancellation.cancelled() => return,
            result = sample => result,
        };
        match result {
            Ok(false) => return,
            Ok(true) => {},
            Err(error) => {
                watcher = None;
                tracing::warn!(code = %error.code, stream = %stream.name(), "Could not advance a pool source watch");
            }
        }
        tokio::select! {
            _ = cancellation.cancelled() => return,
            _ = tokio::time::sleep(SAMPLE_EVERY) => {}
        }
    }
}

async fn departed(log: &PoolLog, wait: &SourceWait) -> bool {
    match log.database(wait.db.0).head_with_epoch().await {
        Ok((head, epoch)) => matches!(head.value, Head::End { .. })
            || epoch > wait.epoch
            || (epoch == wait.epoch && !matches!(head.value, Head::Cold(..))),
        Err(Refusal::NotFound) => true,
        Err(_) => false,
    }
}

async fn queue_ready(registers: &Registers, pool: &Pool, stream: &SourceStream, observed: u64, wakes: &Semaphore) -> Result<()> {
    if observed == 0 { return Ok(()); }
    let shared = registers.shared();
    let watches = shared.source_watches();
    let mut after = None;
    let mut failed = None;
    loop {
        let ready = watches.ready(pool, stream, Some(observed), after.as_deref(), WAKE_PAGE).await?;
        if ready.is_empty() {
            if let Some(error) = failed { return Err(error); }
            if after.take().is_none() { break; }
            continue;
        }
        after = ready.last().map(|wait| wait.key().to_owned());
        let watches = &watches;
        let outcomes = stream::iter(ready.into_iter().map(|wait| async move {
            let _permit = wakes.acquire().await.expect("the wake semaphore stays open");
            let at = i64::try_from(wait.epoch).map_err(|_| Anomaly::fault("rtdb/source-watch", "The parked epoch exceeds timer range"))?;
            let marker = DueMarker::of_db(pool.clone(), at, DueKind::Source, wait.db);
            registers.timers().arm_named(&marker, "source-watch", Some(&format!("{EPOCH}{}", wait.epoch))).await?;
            watches.clear(wait).await
        })).buffer_unordered(WAKE_CONCURRENCY);
        futures::pin_mut!(outcomes);
        while let Some(outcome) = outcomes.next().await {
            failed = failed.or_else(|| outcome.err());
        }
    }
    watches.sample::<SourceBinding>(pool, stream).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upstream_consumers_of_different_cells_and_pools_use_different_groups() {
        let a = Cell::new("a");
        let p = Pool::new("p");
        let group = group_id(&a, &p, "topic");
        assert_ne!(group, group_id(&Cell::new("b"), &p, "topic"));
        assert_ne!(group, group_id(&a, &Pool::new("q"), "topic"));
        assert_ne!(group, group_id(&a, &p, "other"));
    }

    #[tokio::test]
    async fn one_drain_arms_every_ready_database_and_retires_the_empty_stream() {
        let registers = Registers::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()));
        let pool = Pool::new("p");
        let epoch = 5;
        let count = WAKE_PAGE as u128 * 2 + 1;
        let current = Db(uuid::Uuid::from_u128(count + 1));
        let binding = SourceBinding {
            owner: *current.0.as_bytes(), kind: "kafka".into(), settings: Vec::new(),
            credential: rtdb_format::source::CredentialRef::new("source").unwrap(),
            rewound: false, bound_at: 1, snapshot_until: None,
        };
        let shared = registers.shared();
        let watches = shared.source_watches();
        let wakes = Semaphore::new(WAKE_CONCURRENCY);
        for id in 1..=count {
            let db = Db(uuid::Uuid::from_u128(id));
            watches.subscribe(&pool, "topic", &binding, db, epoch, 10).await.unwrap();
        }
        watches.subscribe(&pool, "topic", &binding, current, epoch, 20).await.unwrap();
        let shard = rtdb_store::sha256(b"topic")[0] % SOURCE_WATCH_SHARDS;
        let mut index = None;
        watches.refresh_index(&pool, shard, &mut index).await.unwrap();
        let stream = index.as_ref().unwrap().streams().next().unwrap();
        let timers = registers.timers();

        let observed = watches.advance::<SourceBinding>(&pool, &stream, 20).await.unwrap().unwrap();
        queue_ready(&registers, &pool, &stream, observed, &wakes).await.unwrap();
        for id in 1..=count {
            let db = Db(uuid::Uuid::from_u128(id));
            let armed = timers.markers_of(&pool, &db.to_string()).await.unwrap();
            assert_eq!(armed, [DueMarker::of_db(pool.clone(), epoch as i64, DueKind::Source, db)]);
            assert_eq!(timers.marker_name(&armed[0]).await.unwrap().as_deref(), Some("source-epoch:5"));
        }
        assert!(timers.markers_of(&pool, &current.to_string()).await.unwrap().is_empty());

        let observed = watches.advance::<SourceBinding>(&pool, &stream, 21).await.unwrap().unwrap();
        queue_ready(&registers, &pool, &stream, observed, &wakes).await.unwrap();
        assert_eq!(timers.markers_of(&pool, &current.to_string()).await.unwrap(),
            [DueMarker::of_db(pool.clone(), epoch as i64, DueKind::Source, current)]);
        watches.refresh_index(&pool, shard, &mut index).await.unwrap();
        assert_eq!(index.as_ref().unwrap().streams().count(), 0);
        assert!(watches.sample::<SourceBinding>(&pool, &stream).await.unwrap().is_none());
    }
}
