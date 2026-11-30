use std::{
    io::{self, BufRead, Write},
    path::{Path, PathBuf},
};

use serde_json::{Value, json};
use signed_logkeeper::stream::testing::{Cluster, Options};
use uuid::Uuid;

const PRINCIPAL: &str = "urn:logkeeper:client:rtdb-local-recovery";

async fn start_cluster(path: &Path) -> io::Result<(Cluster, Value)> {
    let cluster = Cluster::start(Options::new([PRINCIPAL]).directory(path)).await?;
    cluster.credentials(PRINCIPAL)?;
    let journal = json!({
        "url": cluster.url(),
        "anchor": cluster.anchor_file(),
        "tls_dir": cluster.credentials_dir(PRINCIPAL),
        "keepers": cluster.keepers().iter().map(|id| Uuid::from_u128(id.0)).collect::<Vec<_>>(),
    });
    Ok((cluster, journal))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> io::Result<()> {
    let root = PathBuf::from(std::env::args_os().nth(1)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Expected a new data directory"))?);
    std::fs::create_dir(&root)?;
    let root = root.canonicalize()?;
    let (mut source, source_journal) = start_cluster(&root.join("source")).await?;
    let (mut destination, destination_journal) = start_cluster(&root.join("destination")).await?;
    let (mut authority, authority_journal) = start_cluster(&root.join("authority")).await?;
    let authority_profile = root.join("activation.json");
    std::fs::write(&authority_profile, json!({"shards": [authority_journal]}).to_string())?;
    let voters = source.keepers();
    let mut output = io::stdout().lock();
    writeln!(output, "{}", json!({
        "source": source_journal, "destination": destination_journal, "authority": authority_profile,
    }))?;
    output.flush()?;
    for line in io::stdin().lock().lines() {
        match line?.as_str() {
            "lose-quorum" => {
                source.lose(&voters[1..]).await?;
                writeln!(output, "ok")?;
                output.flush()?;
            }
            "shutdown" => break,
            _ => return Err(io::Error::new(io::ErrorKind::InvalidInput, "Unknown recovery fixture command")),
        }
    }
    source.shutdown().await?;
    destination.shutdown().await?;
    authority.shutdown().await
}
