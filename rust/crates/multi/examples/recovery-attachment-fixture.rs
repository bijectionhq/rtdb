use std::{collections::{BTreeMap, BTreeSet}, net::Ipv4Addr, path::Path, sync::Arc, time::Duration};

use rtdb_crypt::FileKms;
use rtdb_db::{MultiDatabase, MultiOptions, Role};
use rtdb_node::{Clock, SystemClock};
use rtdb_server::{config::JournalFile, multi::{activation::ActivationAuthority, root_stream::connect_journal}};
use rtdb_storage::{IoRegion, ObjectKey};
use rtdb_types::{Anomaly, Result};

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [profile, vault, name, bucket, endpoint, payload, retained @ ..] = args.as_slice() else {
        return Err(invalid("Expected journal, vault, database, bucket, endpoint, payload and optional retained file IDs"));
    };
    if !bucket.starts_with("rtdb-drill-") || !endpoint.strip_prefix("http://127.0.0.1:")
        .and_then(|port| port.strip_suffix('/')).is_some_and(|port| port.parse::<u16>().is_ok())
    {
        return Err(invalid("Expected a disposable loopback recovery bucket"));
    }
    let binding = JournalFile::read(Path::new(profile))?;
    if !binding.url.contains("@127.0.0.1:") {
        return Err(invalid("Expected the loopback recovery journal"));
    }
    let journal = connect_journal(&binding)?;
    let authority = ActivationAuthority::for_bound_cell(&binding).await?;
    let selected = authority.serving_application(name, &binding.anchor).await?
        .ok_or_else(|| invalid("Expected an open source incarnation in this cell"))?;
    let keys = Arc::new(FileKms::open(Path::new(vault), || SystemClock.now().0)?);
    let mut objects = rtdb_s3::S3Config::new(bucket);
    objects.region = Some("us-east-1".into());
    objects.endpoint = Some(endpoint.clone());
    objects.path_style_access_enabled = true;
    let io = IoRegion::new();
    let result = async {
        let store = objects.open_cell(&ObjectKey::new("multi")?, &BTreeMap::new(), io.clone()).await?;
        let mut database = MultiDatabase::new(MultiOptions {
            database: selected.binding.incarnation, stream: selected.stream, node: Ipv4Addr::LOCALHOST.into(),
            lease_micros: 3_000_000, drift_micros: 250_000,
        }, journal.clone(), store, keys, Arc::new(|| SystemClock.now()))?
            .with_history_journal(journal)
            .with_row_custody()?
            .with_activation_scope(authority.scope(name)?)?
            .with_serving_authority(authority.serving_authority_at(name, selected.binding, selected.serving_epoch)?);
        let mut files = retained.iter().map(|file| file.parse()).collect::<Result<Vec<_>>>()?;
        let candidates = BTreeSet::from([Ipv4Addr::LOCALHOST.into()]);
        tokio::time::timeout(Duration::from_secs(12), async {
            while !matches!(database.tick(&candidates).await?, Role::Writer(_)) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok::<_, Anomaly>(())
        }).await.map_err(|_| invalid("The fixture could not acquire the source writer lease"))??;
        let result = async {
            let file = database.write_file(payload.as_bytes()).await?;
            files.push(file);
            database.checkpoint(files).await?;
            Ok::<_, Anomaly>(file)
        }.await;
        let stopped = database.shutdown_writer().await;
        let file = result?;
        stopped?;
        println!("{file}");
        Ok(())
    }.await;
    io.close_and_wait().await;
    result
}

fn invalid(message: &str) -> Anomaly {
    Anomaly::incorrect("rtdb/test-recovery-attachment", message)
}
