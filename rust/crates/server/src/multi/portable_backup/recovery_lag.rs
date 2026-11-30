use std::{collections::BTreeMap, path::{Path, PathBuf}};

use futures::future::join_all;
use rtdb_node::{Clock, SystemClock};
use rtdb_stream_journal::{Journal, Lsn, StreamId, StreamJournal, text::stream_to_text};
use rtdb_types::{Anomaly, Result};
use serde::Serialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{config::JournalFile, multi::{
    activation::ActivationAuthority, root_stream::{BindingKey, connect_journal, connect_recovery_reader_binding},
}};

#[derive(Clone, Debug)]
pub(super) struct HostedSelection {
    pub(super) authority_journal: PathBuf,
    pub(super) authority: Uuid,
    pub(super) cell: Uuid,
    pub(super) name: String,
}

#[derive(Default, Serialize)]
struct KeeperObservation {
    is_voter: Option<bool>,
    certified_lsn: Option<u64>,
    readable_lsn: Option<u64>,
    lag_records: Option<u64>,
}

pub(super) async fn run(path: &Path, incarnation: Uuid, hosted: Option<HostedSelection>) -> Result<Value> {
    let binding = JournalFile::read(path)?;
    if let Some(hosted) = hosted {
        let authority = JournalFile::read(&hosted.authority_journal)?;
        let authority = ActivationAuthority::connect_reader(&authority, hosted.authority).await?;
        let selected = authority.commissioned_hosted_application(
            &hosted.name, incarnation, hosted.cell, &binding.anchor,
        ).await?;
        let journal = connect_journal(&binding)?;
        return Ok(observe(&journal, selected.stream, incarnation).await);
    }
    let (journal, stream) = connect_recovery_reader_binding(&binding, &BindingKey::Incarnation { incarnation }).await?;
    let stream = stream.ok_or_else(|| Anomaly::incorrect(
        "rtdb/recovery-lag-incarnation",
        "The application root does not bind the requested incarnation",
    ))?;
    Ok(observe(&journal, stream, incarnation).await)
}

async fn observe(journal: &StreamJournal, stream: StreamId, incarnation: Uuid) -> Value {
    let (head, ensemble, survivors) = tokio::join!(
        journal.head(stream),
        journal.verified_ensemble(stream),
        journal.survivors(stream),
    );
    let mut keepers = BTreeMap::new();
    if let Ok(ensemble) = &ensemble {
        for keeper in ensemble {
            keepers.insert(Uuid::from_u128(keeper.keeper().0), KeeperObservation {
                is_voter: Some(true),
                ..KeeperObservation::default()
            });
        }
    }
    if let Ok(survivors) = &survivors {
        let observations = join_all(survivors.iter().map(|survivor| async move {
            let end = survivor.end();
            let readable = end != Lsn(0) && journal.salvage_read(survivor, end, 1).await
                .is_ok_and(|page| page.records.first().is_some_and(|(lsn, _)| *lsn == end));
            (Uuid::from_u128(survivor.keeper().keeper().0), end, readable)
        })).await;
        for (keeper, end, readable) in observations {
            let observation = keepers.entry(keeper).or_insert_with(|| KeeperObservation {
                is_voter: ensemble.is_ok().then_some(false),
                ..KeeperObservation::default()
            });
            observation.certified_lsn = Some(end.0);
            if readable {
                observation.readable_lsn = Some(end.0);
                observation.lag_records = head.as_ref().ok().map(|head| head.0.saturating_sub(end.0));
            }
        }
    }
    json!({
        "incarnation": incarnation,
        "stream": stream_to_text(stream),
        "observed_at_micros": SystemClock.now().0,
        "published_head_lsn": head.as_ref().ok().map(|head| head.0),
        "published_head_error": head.err().map(|error| error.to_string()),
        "ensemble_error": ensemble.err().map(|error| error.to_string()),
        "survivors_error": survivors.err().map(|error| error.to_string()),
        "keepers": keepers,
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use rtdb_stream_journal::{Epoch, Journal, Lsn, StreamId, StreamJournal, testing::{Cluster, Options, genesis}};
    use uuid::Uuid;

    use super::observe;

    const WRITER: &str = "urn:logkeeper:client:rtdb-recovery-observed-writer";
    const READER: &str = "urn:logkeeper:client:rtdb-recovery-observer";

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn recovery_lag_observes_a_lagging_keeper_and_its_catch_up() {
        let mut cluster = Cluster::in_memory(Options::new([WRITER, READER])).await.unwrap();
        let writer = StreamJournal::for_cluster(&cluster, WRITER).unwrap();
        let reader = StreamJournal::for_cluster(&cluster, READER).unwrap();
        let stream = writer.create(genesis(&cluster, 1)).await.unwrap();
        let lagging = cluster.keepers()[0];
        let keeper = Uuid::from_u128(lagging.0).to_string();
        let incarnation = Uuid::new_v4();
        writer.seal(stream, Epoch(1)).await.unwrap();
        writer.append(stream, Epoch(1), Lsn(1), vec![Bytes::from_static(b"first")]).await.unwrap();
        await_readable(&reader, stream, incarnation, &keeper, 1).await;

        cluster.partition(WRITER, lagging);
        writer.append(stream, Epoch(1), Lsn(2), vec![Bytes::from_static(b"second")]).await.unwrap();
        let report = observe(&reader, stream, incarnation).await;
        assert_eq!(report["published_head_lsn"], 2);
        assert_eq!(report["keepers"][&keeper]["is_voter"], true);
        assert_eq!(report["keepers"][&keeper]["readable_lsn"], 1);
        assert_eq!(report["keepers"][&keeper]["lag_records"], 1);

        cluster.heal();
        writer.append(stream, Epoch(1), Lsn(3), vec![Bytes::from_static(b"third")]).await.unwrap();
        await_readable(&reader, stream, incarnation, &keeper, 3).await;
        assert_eq!(observe(&reader, stream, incarnation).await["keepers"][&keeper]["lag_records"], 0);

        cluster.partition(READER, lagging);
        let report = observe(&reader, stream, incarnation).await;
        assert_eq!(report["keepers"][&keeper]["is_voter"], true);
        assert!(report["keepers"][&keeper]["readable_lsn"].is_null());
        assert!(report["keepers"][&keeper]["lag_records"].is_null());
        cluster.shutdown().await.unwrap();
    }

    async fn await_readable(journal: &StreamJournal, stream: StreamId, incarnation: Uuid, keeper: &str, lsn: u64) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if observe(journal, stream, incarnation).await["keepers"][keeper]["readable_lsn"] == lsn {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.unwrap();
    }
}
