use std::{
    collections::BTreeSet,
    io::{self, BufRead, Write},
    path::{Path, PathBuf},
};

use serde_json::{Value, json};
use signed_logkeeper::stream::{
    testing::{Cluster, Options},
    wire::KeeperId,
};
use uuid::Uuid;

const PRINCIPAL: &str = "urn:logkeeper:client:rtdb-local-recovery";

fn select_single_keeper(voters: &[KeeperId], lost: &BTreeSet<KeeperId>, requested: &str) -> io::Result<KeeperId> {
    let parsed = Uuid::parse_str(requested)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "Expected a canonical source keeper UUID"))?;
    let target = voters.iter().copied().find(|id| Uuid::from_u128(id.0) == parsed)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "The requested keeper is not a disposable source voter"))?;
    if lost.contains(&target) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "The requested source keeper was already lost"));
    }
    let remaining = voters.len().saturating_sub(lost.len() + 1);
    if remaining * 2 <= voters.len() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "Losing this keeper would break the surviving source quorum"));
    }
    Ok(target)
}

async fn serve_journal(path: PathBuf, principal: String, allow_isolation: bool) -> io::Result<()> {
    let mut cluster = Cluster::start(Options::new([principal.as_str()]).timed().directory(path.clone())).await?;
    cluster.credentials(&principal)?;
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    println!("{}", cluster.url());
    io::stdout().flush()?;
    let mut interval = tokio::time::interval(std::time::Duration::from_millis(100));
    let voters = cluster.keepers();
    let mut isolated = BTreeSet::new();
    if allow_isolation {
        let ids = voters.iter().map(|id| Uuid::from_u128(id.0)).collect::<Vec<_>>();
        std::fs::write(path.join("keeper-sites.json"), serde_json::to_vec(&ids)?)?;
    }
    #[cfg(unix)]
    loop {
        tokio::select! {
            result = tokio::signal::ctrl_c() => { result?; break; },
            _ = terminate.recv() => break,
            _ = interval.tick(), if allow_isolation => {
                let request = path.join("isolate-keeper");
                if request.is_file() {
                    let requested = std::fs::read_to_string(&request)?;
                    let keeper = select_single_keeper(&voters, &isolated, requested.trim())?;
                    cluster.stop(keeper).await?;
                    std::fs::rename(cluster.data_directory(keeper), path.join("isolated-keeper-media"))?;
                    isolated.insert(keeper);
                    std::fs::rename(request, path.join("isolated-keeper"))?;
                }
            }
        }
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
        let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "Expected --journal DIRECTORY PRINCIPAL [--allow-isolation]");
        let directory = PathBuf::from(args.next().ok_or_else(invalid)?);
        let principal = args.next().and_then(|value| value.into_string().ok()).ok_or_else(invalid)?;
        let allow_isolation = match args.next() {
            None => false,
            Some(flag) if flag == "--allow-isolation" && args.next().is_none() => true,
            Some(_) => return Err(invalid()),
        };
        return serve_journal(directory, principal, allow_isolation).await;
    }
    std::fs::create_dir(&root)?;
    let root = root.canonicalize()?;
    let (mut source, source_journal) = start_cluster(&root.join("source")).await?;
    let (mut destination, destination_journal) = start_cluster(&root.join("destination")).await?;
    let (mut authority, authority_journal) = start_cluster(&root.join("authority")).await?;
    let voters = source.keepers();
    let mut lost_voters = BTreeSet::new();
    let mut output = io::stdout().lock();
    writeln!(output, "{}", json!({
        "source": source_journal, "destination": destination_journal, "authority": authority_journal,
    }))?;
    output.flush()?;
    for line in io::stdin().lock().lines() {
        let command = line?;
        match command.as_str() {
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
                lost_voters.extend(voters[1..].iter().copied());
                writeln!(output, "ok")?;
                output.flush()?;
            }
            "shutdown" => break,
            other => {
                let Some(requested) = other.strip_prefix("lose-keeper ") else {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, "Unknown recovery fixture command"));
                };
                let target = select_single_keeper(&voters, &lost_voters, requested)?;
                source.lose(&[target]).await?;
                lost_voters.insert(target);
                writeln!(output, "ok")?;
                output.flush()?;
            }
        }
    }
    source.shutdown().await?;
    destination.shutdown().await?;
    authority.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_keeper_loss_stays_within_the_disposable_source_quorum() {
        let voters = [KeeperId(1), KeeperId(2), KeeperId(3)];
        let mut lost = BTreeSet::new();
        let target = select_single_keeper(&voters, &lost, &Uuid::from_u128(2).to_string()).unwrap();
        assert_eq!(target, KeeperId(2));
        lost.insert(target);

        assert!(select_single_keeper(&voters, &lost, &Uuid::from_u128(2).to_string()).is_err());
        assert!(select_single_keeper(&voters, &lost, &Uuid::from_u128(3).to_string()).is_err());
        assert!(select_single_keeper(&voters, &BTreeSet::new(), &Uuid::from_u128(99).to_string()).is_err());
        assert!(select_single_keeper(&voters, &BTreeSet::new(), "not-a-uuid").is_err());
    }
}
