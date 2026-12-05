use std::{collections::BTreeMap, sync::Arc, time::Duration};

use rtdb_identity::Clock as _;
use rtdb_store::directory::{Cell, Db, Pool};
use crate::registers::{Registers, member::MemberKey, due::{DueKind, DueMarker}};
use rtdb_tx::external_source::{SourceFactories, SourceWatch, unknown_source_kind};
use rtdb_types::{Anomaly, HostClock, Result, source::{SourceBinding, SourceCursor}};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::membership::Membership;

const SAMPLE_EVERY: Duration = Duration::from_secs(5);
const WAKE_BATCH: usize = 64;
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

pub async fn run(
    registers: Registers, cell: Cell, pool: Pool, member: MemberKey, kinds: SourceFactories, clock: &dyn HostClock,
    membership: &Membership, cancellation: CancellationToken,
) {
    let mut owned = BTreeMap::<String, tokio_util::sync::DropGuard>::new();
    loop {
        let ownership = async {
            let Some(snapshot) = membership.pool(&pool) else { return Ok(std::collections::BTreeSet::new()); };
            let streams = registers.shared().source_watches().streams(&pool).await?;
            Ok::<_, Anomaly>(streams.into_iter().filter(|stream| {
                snapshot.ranks_first(&member.node, &format!("source-watch/{pool}/{stream}"), clock.unix_millis())
            }).collect::<std::collections::BTreeSet<_>>())
        };
        let visible = tokio::select! {
            _ = cancellation.cancelled() => return,
            result = ownership => result,
        };
        match visible {
            Ok(visible) => {
                owned.retain(|stream, _| visible.contains(stream));
                for stream in visible {
                    owned.entry(stream.clone()).or_insert_with(|| {
                        let cancel = cancellation.child_token();
                        tokio::spawn(run_stream(registers.clone(), cell.clone(), pool.clone(), stream, kinds.clone(), cancel.clone()));
                        cancel.drop_guard()
                    });
                }
            }
            Err(error) => {
                owned.clear();
                tracing::warn!(code = %error.code, "Could not read source watch ownership");
            }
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

async fn run_stream(registers: Registers, cell: Cell, pool: Pool, stream: String, kinds: SourceFactories, cancellation: CancellationToken) {
    let group = group_id(&cell, &pool, &stream);
    let mut watcher: Option<Box<dyn SourceWatch>> = None;
    loop {
        let sample = async {
            let watches = registers.shared().source_watches();
            if watcher.is_none() {
                let binding = watches.binding(&pool, &stream).await?.ok_or_else(|| {
                    Anomaly::fault("rtdb/source-watch", "The upstream subscription was removed")
                })?;
                let kind = kinds.get(&binding.kind).ok_or_else(|| unknown_source_kind(&binding.kind))?;
                watcher = Some(kind.watch(&binding, &group).await?);
            }
            let watcher = watcher.as_mut().expect("the upstream source observer is open");
            let previous = watches.observed(&pool, &stream).await?;
            let offset = watcher.sample(previous).await?;
            let observed = if offset > previous { watches.advance(&pool, &stream, offset).await? } else { previous };
            watcher.acknowledge(observed).await?;
            queue_ready(&registers, &pool, &stream, observed).await
        };
        let result = tokio::select! {
            _ = cancellation.cancelled() => return,
            result = sample => result,
        };
        if let Err(error) = result {
            watcher = None;
            tracing::warn!(code = %error.code, %stream, "Could not advance a pool source watch");
        }
        tokio::select! {
            _ = cancellation.cancelled() => return,
            _ = tokio::time::sleep(SAMPLE_EVERY) => {}
        }
    }
}

pub async fn queue_ready(registers: &Registers, pool: &Pool, stream: &str, observed: u64) -> Result<()> {
    if observed == 0 { return Ok(()); }
    let watches = registers.shared().source_watches();
    for wait in watches.ready(pool, stream, observed, WAKE_BATCH).await? {
        let at = i64::try_from(wait.epoch).map_err(|_| Anomaly::fault("rtdb/source-watch", "The parked epoch exceeds timer range"))?;
        let marker = DueMarker::of_db(pool.clone(), at, DueKind::Source, wait.db);
        registers.timers().arm_named(&marker, "source-watch", Some(&format!("{EPOCH}{}", wait.epoch))).await?;
        watches.clear(wait).await?;
    }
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
}
