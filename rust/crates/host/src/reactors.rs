//! A bound reactor group owns its threads until shutdown or startup rollback.
#[path = "reactors_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reactors_step;
use reactors_step as step;

use std::{future::Future, io, net::SocketAddr, num::NonZeroUsize, thread};
use tokio_util::sync::{CancellationToken, DropGuard};
use rtdb_value::error::{Anomaly, Result};

fn failure(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_net::errors::BIND_FAILED, format!("Ingress reactor: {error}"))
}

#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
fn pin(index: usize) -> io::Result<()> {
    // SAFETY: both masks have libc's exact size. Only an in-range bit from
    // the calling thread's allowed set is written to the singleton mask.
    unsafe {
        let size = std::mem::size_of::<libc::cpu_set_t>();
        let mut allowed: libc::cpu_set_t = std::mem::zeroed();
        if libc::sched_getaffinity(0, size, &mut allowed) != 0 {
            return Err(io::Error::last_os_error());
        }
        let cpu = (0..libc::CPU_SETSIZE as usize)
            .filter(|&cpu| libc::CPU_ISSET(cpu, &allowed))
            .nth(index)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "more workers than allowed CPUs"))?;
        let mut selected: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut selected);
        if libc::sched_setaffinity(0, size, &selected) != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn pin(_: usize) -> io::Result<()> { Ok(()) }

pub(crate) struct Reactors {
    pub address: SocketAddr,
    start: CancellationToken,
    stop: CancellationToken,
    _rollback: DropGuard,
    threads: Vec<thread::JoinHandle<Result<()>>>,
}

impl Reactors {
    pub(crate) async fn bind<F, Serve>(address: SocketAddr, count: NonZeroUsize, bind: F) -> Result<Self>
    where
        F: Fn(usize, SocketAddr, CancellationToken) -> Result<(SocketAddr, Serve)> + Clone + Send + 'static,
        Serve: Future<Output = Result<()>> + 'static,
    {
        let stop = CancellationToken::new();
        let mut group = Self {
            address, start: CancellationToken::new(), _rollback: stop.clone().drop_guard(),
            stop, threads: Vec::new(),
        };
        for index in 0..count.get() {
            let (ready, bound) = tokio::sync::oneshot::channel();
            let (start, stop, bind, address) = (group.start.clone(), group.stop.clone(), bind.clone(), group.address);
            let worker = thread::Builder::new().name(format!("ingress-{index}")).spawn(move || {
                let _exit = stop.clone().drop_guard();
                pin(index).map_err(failure)?;
                let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(failure)?;
                runtime.block_on(async move {
                    let (local, serve) = bind(index, address, stop.clone())?;
                    if ready.send(local).is_err() { return Ok(()); }
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => Ok(()),
                        _ = start.cancelled() => serve.await,
                    }
                })
            });
            match worker {
                Ok(worker) => group.threads.push(worker),
                Err(error) => {
                    group.join().await?;
                    return Err(failure(error));
                }
            }
            // Worker zero resolves port zero before any sibling binds.
            match bound.await {
                Ok(local) => group.address = local,
                Err(error) => {
                    group.join().await?;
                    return Err(failure(error));
                }
            }
        }
        Ok(group)
    }

    pub(crate) async fn run(self, shutdown: impl Future<Output = ()>) -> Result<()> {
        self.start.cancel();
        tokio::select! {
            _ = shutdown => (),
            _ = self.stop.cancelled() => (),
        }
        self.join().await
    }

    async fn join(self) -> Result<()> {
        self.stop.cancel();
        tokio::task::spawn_blocking(move || {
            let mut result = Ok(());
            for worker in self.threads {
                let outcome = worker.join().unwrap_or_else(|_| Err(failure("worker panicked")));
                result = result.and(outcome);
            }
            result
        }).await.map_err(failure)?
    }
}

pub(crate) fn quota(total: usize, count: NonZeroUsize, index: usize) -> Result<usize> {
    step::quota(total, count.get(), index, tokio::sync::Semaphore::MAX_PERMITS)
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_NODE_CONFIG, "Invalid connection budget for reactor count"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::IngressTopology;

    #[test]
    fn budgets_and_shards_cover_each_worker() {
        let count = NonZeroUsize::new(3).unwrap();
        let topology = IngressTopology::ThreadPerCore(count);
        assert_eq!([0, 1, 2].map(|i| quota(10, count, i).unwrap()), [4, 3, 3]);
        assert!(quota(2, count, 0).is_err());
        assert_eq!([0, 1, 2].map(|i| quota(3, count, i).unwrap()), [1, 1, 1]);
        let limit = tokio::sync::Semaphore::MAX_PERMITS;
        assert_eq!((0..3).map(|i| quota(limit, count, i).unwrap()).sum::<usize>(), limit);
        assert!(quota(limit + 1, count, 0).is_err());
        assert_eq!([3, 4, 5].map(|i| topology.worker_for_shard(i)), [0, 1, 2]);
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn concurrent_connections_stay_on_accepting_threads_until_shutdown() {
        use rtdb_net::{Network, TcpNetwork};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let net = TcpNetwork::new(rtdb_effects::system::monotonic());
        let count = NonZeroUsize::new(2).unwrap();
        let group = Reactors::bind("127.0.0.1:0".parse().unwrap(), count, move |index, addr, stop| {
            let mut socket = net.bind_reuse_port(addr)?;
            let local = socket.local_addr().as_tcp().unwrap();
            let owner = thread::current().id();
            Ok((local, async move {
                loop {
                    tokio::select! {
                        _ = stop.cancelled() => return Ok(()),
                        stream = socket.accept() => {
                            let mut stream = stream?;
                            tokio::spawn(async move {
                                let value = stream.read_u8().await.unwrap();
                                tokio::task::yield_now().await;
                                assert_eq!(owner, thread::current().id());
                                stream.write_all(&[index as u8, value]).await.unwrap();
                            });
                        }
                    }
                }
            }))
        }).await.unwrap();
        let address = group.address;
        let stop = CancellationToken::new();
        let serving = tokio::spawn(group.run(stop.clone().cancelled_owned()));
        let requests = (0..64u8).map(|value| async move {
            let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
            stream.write_u8(value).await.unwrap();
            let worker = stream.read_u8().await.unwrap();
            assert!(worker < 2);
            assert_eq!(stream.read_u8().await.unwrap(), value);
            worker
        });
        let within = std::time::Duration::from_secs(10);
        let workers = tokio::time::timeout(within, futures::future::join_all(requests)).await.unwrap();
        if cfg!(target_os = "linux") {
            assert!(workers.contains(&0) && workers.contains(&1));
        }
        stop.cancel();
        tokio::time::timeout(within, serving).await.unwrap().unwrap().unwrap();
        assert!(tokio::net::TcpStream::connect(address).await.is_err());
    }
}
