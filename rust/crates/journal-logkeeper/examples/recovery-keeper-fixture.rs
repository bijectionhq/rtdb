use std::{
    io::{self, BufRead, Write},
    path::{Path, PathBuf},
};

use serde_json::{Value, json};
use signed_logkeeper::stream::testing::{Cluster, Options};
use uuid::Uuid;

const PRINCIPAL: &str = "urn:logkeeper:client:rtdb-local-recovery";

async fn serve_journal(path: PathBuf, principal: String) -> io::Result<()> {
    let mut cluster = Cluster::start(Options::new([principal.as_str()]).timed().directory(path)).await?;
    cluster.credentials(&principal)?;
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    println!("{}", cluster.url());
    io::stdout().flush()?;
    #[cfg(unix)]
    tokio::select! {
        result = tokio::signal::ctrl_c() => result?,
        _ = terminate.recv() => (),
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    cluster.shutdown().await
}

async fn start_cluster(path: &Path) -> io::Result<(Cluster, Value)> {
    let cluster = Cluster::start(Options::new([PRINCIPAL]).timed().directory(path)).await?;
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
    let mut args = std::env::args_os().skip(1);
    let root = PathBuf::from(args.next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Expected a new data directory"))?);
    if root == Path::new("--journal") {
        let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "Expected --journal DIRECTORY PRINCIPAL");
        let directory = PathBuf::from(args.next().ok_or_else(invalid)?);
        let principal = args.next().and_then(|value| value.into_string().ok()).ok_or_else(invalid)?;
        if args.next().is_some() { return Err(invalid()); }
        return serve_journal(directory, principal).await;
    }
    std::fs::create_dir(&root)?;
    let root = root.canonicalize()?;
    let (mut source, source_journal) = start_cluster(&root.join("source")).await?;
    let (mut destination, destination_journal) = start_cluster(&root.join("destination")).await?;
    let (mut authority, authority_journal) = start_cluster(&root.join("authority")).await?;
    let voters = source.keepers();
    let mut output = io::stdout().lock();
    writeln!(output, "{}", json!({
        "source": source_journal, "destination": destination_journal, "authority": authority_journal,
    }))?;
    output.flush()?;
    for line in io::stdin().lock().lines() {
        match line?.as_str() {
            "stop-quorum" => {
                for &keeper in &voters[1..] {
                    source.stop(keeper).await?;
                }
                writeln!(output, "ok")?;
                output.flush()?;
            }
            "restore-quorum" => {
                for &keeper in &voters[1..] {
                    source.restart(keeper).await?;
                }
                writeln!(output, "ok")?;
                output.flush()?;
            }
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
