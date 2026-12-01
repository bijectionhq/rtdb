use std::{
    net::SocketAddr,
    sync::{Arc, OnceLock},
    time::Duration,
};

use rtdb_types::{Anomaly, Result};
use serde::Serialize;
use tokio::{io::AsyncWriteExt, net::TcpListener, sync::Semaphore};
use tokio_util::sync::CancellationToken;

struct Admissions {
    limit: usize,
    permits: Arc<Semaphore>,
}

impl Admissions {
    fn occupied(&self) -> usize {
        self.limit - self.permits.available_permits()
    }
}

/// Read-only access to the existing gateway admission pools.
#[derive(Default)]
pub struct GatewayLoad {
    pgwire: OnceLock<Admissions>,
    flight: OnceLock<Admissions>,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
pub(crate) struct Sample {
    pub(crate) pgwire_sessions: usize,
    pub(crate) flight_calls: usize,
}

impl GatewayLoad {
    pub(super) fn observe_pgwire(&self, limit: usize, permits: Arc<Semaphore>) -> Result<()> {
        register(&self.pgwire, limit, permits)
    }

    pub(crate) fn observe_flight(&self, limit: usize, permits: Arc<Semaphore>) -> Result<()> {
        register(&self.flight, limit, permits)
    }

    pub(crate) fn sample(&self, has_flight: bool) -> Option<Sample> {
        Some(Sample {
            pgwire_sessions: self.pgwire.get()?.occupied(),
            flight_calls: if has_flight {
                self.flight.get()?.occupied()
            } else {
                0
            },
        })
    }

    /// Sends one observation per connection. The endpoint exposes only
    /// aggregate process load and is available exclusively on loopback.
    pub async fn serve(
        &self,
        address: SocketAddr,
        has_flight: bool,
        cancellation: CancellationToken,
    ) -> Result<()> {
        if !address.ip().is_loopback() {
            return Err(Anomaly::incorrect(
                "rtdb.multi/gateway-load-address",
                "Gateway load requires a loopback address",
            ));
        }
        let listener = TcpListener::bind(address).await.map_err(super::io)?;
        loop {
            let (mut client, _) = tokio::select! {
                _ = cancellation.cancelled() => return Ok(()),
                connection = listener.accept() => connection.map_err(super::io)?,
            };
            let mut response =
                serde_json::to_vec(&self.sample(has_flight)).expect("a gateway sample serializes");
            response.push(b'\n');
            let _ =
                tokio::time::timeout(Duration::from_millis(250), client.write_all(&response)).await;
        }
    }
}

fn register(slot: &OnceLock<Admissions>, limit: usize, permits: Arc<Semaphore>) -> Result<()> {
    slot.set(Admissions { limit, permits }).map_err(|_| {
        Anomaly::incorrect(
            "rtdb.multi/gateway-load-pool",
            "A gateway load observer monitors one pool per protocol",
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gateway_load_counts_only_live_admission_permits() {
        let load = GatewayLoad::default();
        assert_eq!(load.sample(false), None);
        let pgwire = Arc::new(Semaphore::new(4));
        load.observe_pgwire(4, pgwire.clone()).unwrap();
        assert_eq!(
            load.sample(false),
            Some(Sample {
                pgwire_sessions: 0,
                flight_calls: 0
            })
        );
        assert_eq!(load.sample(true), None);

        let flight = Arc::new(Semaphore::new(4));
        load.observe_flight(4, flight.clone()).unwrap();
        let pgwire_session = pgwire.try_acquire().unwrap();
        let flight_call = flight.try_acquire().unwrap();
        assert_eq!(
            load.sample(true),
            Some(Sample {
                pgwire_sessions: 1,
                flight_calls: 1
            })
        );

        drop(pgwire_session);
        assert_eq!(
            load.sample(true),
            Some(Sample {
                pgwire_sessions: 0,
                flight_calls: 1
            })
        );
        drop(flight_call);
        assert_eq!(
            load.sample(true),
            Some(Sample {
                pgwire_sessions: 0,
                flight_calls: 0
            })
        );
    }

    #[tokio::test]
    async fn gateway_load_tracks_connections_admitted_by_pgwire() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let load = Arc::new(GatewayLoad::default());
        let cancellation = CancellationToken::new();
        let options = super::super::GatewayOptions {
            load: Some(load.clone()),
            ..super::super::GatewayOptions::new(crate::capability::CellSecret::generate().unwrap().into())
        };
        let serving = tokio::spawn(super::super::serve(
            listener,
            rtdb_directory::MemoryDirectory::new(),
            options,
            cancellation.clone(),
        ));

        async fn await_sessions(load: &GatewayLoad, count: usize) {
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if load
                        .sample(false)
                        .is_some_and(|sample| sample.pgwire_sessions == count)
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }

        let client = tokio::net::TcpStream::connect(address).await.unwrap();
        await_sessions(&load, 1).await;
        drop(client);
        await_sessions(&load, 0).await;
        cancellation.cancel();
        serving.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn gateway_load_refuses_non_loopback_bindings() {
        let load = GatewayLoad::default();
        let address = "0.0.0.0:0".parse().unwrap();
        let result = load.serve(address, false, CancellationToken::new()).await;
        assert_eq!(result.unwrap_err().code, "rtdb.multi/gateway-load-address");
    }
}
