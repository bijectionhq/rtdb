//! Passive handle on one launched RTDB service process: its own process group, its ready-file handshake, its exit,
//! and `SIGKILL` of the whole group.
//!
//! A launch runs the binary in a fresh process group with its output in a log file under the launch's directory, and
//! completes once the binary publishes its ready file.
//! Dropping the handle kills the group, so a case that times out or is cancelled leaves no process behind.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use rustix::process::{Pid, Signal, kill_process_group};
use tokio::process::ChildStdin;
use tokio::sync::watch;

use crate::clients::{Endpoint, PgwireTls, ServiceEndpoints};

/// How often a launch polls for the ready file.
const READY_POLL: Duration = Duration::from_millis(50);

/// The bytes of service output a launch failure quotes.
const LOG_TAIL_BYTES: u64 = 4096;

/// The database and user every launched RTDB service serves to the acceptance suite.
const DATABASE: &str = "rtdb";
const USERNAME: &str = "rtdb";

/// How a binary is launched and how it announces that it serves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadyProtocol {
    /// An `rtdb-host` acceptance fixture (`acceptance_pgwire`): `BINARY READY ISOLATED`, whose ready file holds the
    /// pgwire port on loopback once it serves the `rtdb` database and `ISOLATED` more named `rtdb_case_<n>`.
    FixturePort { isolated_databases: u32 },
    /// A password-protected fixture launched with `--tls`, which reports its private TLS identity in the ready file.
    FixtureTls { isolated_databases: u32 },
    /// The `rtdb` binary: `rtdb run --config CONFIG --ready-file READY --parent-stdin`, whose ready file holds the local
    /// process receipt naming its TLS client address or loopback fixture addresses.
    LocalProcess { config: PathBuf, database: Option<String>, tls: Option<PgwireTls> },
}

/// One binary to launch and the protocol it speaks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Launch {
    pub binary: PathBuf,
    pub protocol: ReadyProtocol,
    pub ready_timeout: Duration,
}

/// Passive: one running service process, the leader of its own process group.
pub struct ServiceProcess {
    leader: GroupLeader,
    endpoints: ServiceEndpoints,
}

impl ServiceProcess {
    /// Launches `launch` with its ready file and output log under `directory`, distinguished by `incarnation`, and
    /// waits until it serves.
    pub async fn launch(launch: &Launch, directory: &Path, incarnation: u32) -> Result<Self, String> {
        let ready = directory.join(format!("ready-{incarnation}"));
        let log = directory.join(format!("service-{incarnation}.log"));
        let output = std::fs::File::create(&log).map_err(|error| format!("create {}: {error}", log.display()))?;
        let errors = output.try_clone().map_err(|error| format!("clone {}: {error}", log.display()))?;

        let mut command = tokio::process::Command::new(&launch.binary);
        match &launch.protocol {
            ReadyProtocol::FixturePort { isolated_databases } => {
                command.arg(&ready).arg(isolated_databases.to_string()).stdin(Stdio::null());
            }
            ReadyProtocol::FixtureTls { isolated_databases } => {
                command.arg(&ready).arg(isolated_databases.to_string()).arg("--tls").stdin(Stdio::null());
            }
            ReadyProtocol::LocalProcess { config, .. } => {
                command
                    .arg("run")
                    .arg("--config")
                    .arg(config)
                    .arg("--ready-file")
                    .arg(&ready)
                    .arg("--parent-stdin")
                    .stdin(Stdio::piped());
            }
        }
        command.stdout(output).stderr(errors).process_group(0).kill_on_drop(true);
        let mut child = command
            .spawn()
            .map_err(|error| format!("launch {}: {error}", launch.binary.display()))?;
        let group = child
            .id()
            .and_then(|id| i32::try_from(id).ok())
            .and_then(Pid::from_raw)
            .ok_or_else(|| format!("{} has no process id", launch.binary.display()))?;
        let stdin = child.stdin.take();
        let (report, exit) = watch::channel(None);
        tokio::spawn(async move {
            let status = match child.wait().await {
                Ok(status) => describe(status),
                Err(error) => format!("wait failed: {error}"),
            };
            let _ = report.send(Some(status));
        });
        let leader = GroupLeader { group, exit, log, _stdin: stdin };

        let clock = rtdb_effects::system::monotonic();
        let deadline = clock.now() + launch.ready_timeout;
        loop {
            tokio::select! {
                biased;
                status = leader.exited() => {
                    return Err(format!(
                        "{} exited before it served ({status}){}",
                        launch.binary.display(),
                        leader.log_tail()
                    ));
                }
                () = tokio::time::sleep(READY_POLL) => {}
            }
            if let Some(endpoints) = read_ready(&launch.protocol, &ready)? {
                return Ok(Self { leader, endpoints });
            }
            if clock.now() >= deadline {
                let tail = leader.log_tail();
                leader.kill().await;
                return Err(format!(
                    "{} did not serve within {:?}{tail}",
                    launch.binary.display(),
                    launch.ready_timeout
                ));
            }
        }
    }

    /// The endpoints the process serves.
    pub fn endpoints(&self) -> &ServiceEndpoints {
        &self.endpoints
    }

    /// Completes with the process's exit status once it exits.
    pub fn exited(&self) -> impl std::future::Future<Output = String> + Send + 'static {
        self.leader.exited()
    }

    /// Kills the whole process group with `SIGKILL` and returns the leader's exit status.
    pub async fn kill(self) -> String {
        self.leader.kill().await
    }

    /// The last lines of the process's output, for a failure message.
    pub fn log_tail(&self) -> String {
        self.leader.log_tail()
    }
}

/// The leader of a launched process group, which kills the group when dropped.
struct GroupLeader {
    group: Pid,
    exit: watch::Receiver<Option<String>>,
    log: PathBuf,
    /// Held open so that a `--parent-stdin` process runs until the leader is dropped.
    _stdin: Option<ChildStdin>,
}

impl GroupLeader {
    fn exited(&self) -> impl std::future::Future<Output = String> + Send + 'static {
        let mut exit = self.exit.clone();
        async move {
            match exit.wait_for(Option::is_some).await {
                Ok(status) => status.clone().unwrap_or_default(),
                Err(_) => "the exit monitor stopped".to_owned(),
            }
        }
    }

    async fn kill(self) -> String {
        self.signal_group();
        self.exited().await
    }

    fn log_tail(&self) -> String {
        log_tail(&self.log)
    }

    fn signal_group(&self) {
        if self.exit.borrow().is_none() {
            let _ = kill_process_group(self.group, Signal::KILL);
        }
    }
}

impl Drop for GroupLeader {
    fn drop(&mut self) {
        self.signal_group();
    }
}

/// The endpoints a complete ready file announces, or `None` while it is absent or incomplete.
fn read_ready(protocol: &ReadyProtocol, ready: &Path) -> Result<Option<ServiceEndpoints>, String> {
    let Ok(contents) = std::fs::read_to_string(ready) else {
        return Ok(None);
    };
    match protocol {
        ReadyProtocol::FixturePort { .. } => Ok(contents.trim().parse::<u16>().ok().map(|port| ServiceEndpoints {
            pgwire: Endpoint { host: "127.0.0.1".to_owned(), port },
            pgwire_tls: None,
            local_grpc: None,
            database: DATABASE.to_owned(),
            username: USERNAME.to_owned(),
        })),
        ReadyProtocol::FixtureTls { .. } => {
            #[derive(serde::Deserialize)]
            struct Ready {
                port: u16,
                tls: PgwireTls,
            }
            if !contents.ends_with('\n') {
                return Ok(None);
            }
            let receipt: Ready = serde_json::from_str(&contents)
                .map_err(|error| format!("malformed TLS fixture receipt {}: {error}", ready.display()))?;
            Ok(Some(ServiceEndpoints {
                pgwire: Endpoint { host: "127.0.0.1".to_owned(), port: receipt.port },
                pgwire_tls: Some(receipt.tls),
                local_grpc: None,
                database: DATABASE.to_owned(),
                username: USERNAME.to_owned(),
            }))
        }
        ReadyProtocol::LocalProcess { database, tls, .. } => {
            if !contents.ends_with('\n') {
                return Ok(None);
            }
            let receipt: serde_json::Value = serde_json::from_str(&contents)
                .map_err(|error| format!("malformed ready receipt {}: {error}", ready.display()))?;
            let address = |name: &str| -> Result<Option<SocketAddr>, String> {
                match receipt.get(name) {
                    None | Some(serde_json::Value::Null) => Ok(None),
                    Some(serde_json::Value::String(address)) => {
                        let address: SocketAddr = address
                            .parse()
                            .map_err(|error| format!("ready receipt {name} address '{address}': {error}"))?;
                        if !address.ip().is_loopback() {
                            return Err(format!("ready receipt {name} must be loopback"));
                        }
                        Ok(Some(address))
                    }
                    Some(other) => Err(format!("ready receipt {name} is not an address: {other}")),
                }
            };
            let pgwire_key = if tls.is_some() { "client" } else { "localPgwire" };
            let pgwire = address(pgwire_key)?
                .ok_or_else(|| format!("ready receipt {} names no {pgwire_key} address", ready.display()))?;
            Ok(Some(ServiceEndpoints {
                pgwire: Endpoint { host: pgwire.ip().to_string(), port: pgwire.port() },
                pgwire_tls: tls.clone(),
                local_grpc: address("localGrpc")?,
                database: database.clone().unwrap_or_else(|| DATABASE.to_owned()),
                username: USERNAME.to_owned(),
            }))
        }
    }
}

fn describe(status: ExitStatus) -> String {
    use std::os::unix::process::ExitStatusExt;
    match (status.code(), status.signal()) {
        (Some(code), _) => format!("exit code {code}"),
        (None, Some(signal)) => format!("signal {signal}"),
        (None, None) => status.to_string(),
    }
}

fn log_tail(log: &Path) -> String {
    use std::io::{Read, Seek, SeekFrom};
    let Ok(mut file) = std::fs::File::open(log) else {
        return String::new();
    };
    let length = file.metadata().map(|metadata| metadata.len()).unwrap_or_default();
    let _ = file.seek(SeekFrom::Start(length.saturating_sub(LOG_TAIL_BYTES)));
    let mut tail = String::new();
    let _ = file.read_to_string(&mut tail);
    let tail = tail.trim();
    if tail.is_empty() { String::new() } else { format!("\n--- {} ---\n{tail}", log.display()) }
}

/// Whether a status [`ServiceProcess::exited`] reported is death by `SIGKILL`.
pub fn killed_by_sigkill(status: &str) -> bool {
    status == format!("signal {}", Signal::KILL.as_raw())
}
