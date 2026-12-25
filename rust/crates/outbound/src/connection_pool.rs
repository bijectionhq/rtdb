use std::{future::Future, pin::Pin, sync::Mutex, time::Duration};

use bytes::Bytes;
use http::{Request, Response};
use http_body_util::combinators::UnsyncBoxBody;
use hyper::{body::Incoming, client::conn::http1};
use hyper_util::rt::TokioIo;
use logkeeper_contract::effects::Tick;
use rtdb_net::NetStream;
use rtdb_value::error::Result;

use crate::{Destination, TransportSecurity, connector::transport_error};

const MAX_IDLE_CONNECTIONS: usize = 16;
const MAX_IDLE_TIME: Duration = Duration::from_secs(30);

type BodyError = Box<dyn std::error::Error + Send + Sync>;
pub(crate) type RequestBody = UnsyncBoxBody<Bytes, BodyError>;
type Driver = Pin<Box<http1::Connection<TokioIo<NetStream>, RequestBody>>>;

#[derive(Default)]
pub(crate) struct Pool(Mutex<Vec<IdleConnection>>);

struct IdleConnection {
    since: Tick,
    lease: Lease,
}

pub(crate) struct Lease {
    destination: Destination,
    security: TransportSecurity,
    sender: http1::SendRequest<RequestBody>,
    driver: Option<Driver>,
}

impl Lease {
    pub(crate) async fn drive<T>(&mut self, future: impl Future<Output = T>) -> T {
        drive(&mut self.driver, future).await
    }
}

impl Pool {
    fn take(&self, destination: &Destination, security: &TransportSecurity, now: Tick) -> Option<Lease> {
        let mut idle = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        idle.retain(|entry| crate::outbound_step::pool_entry_reusable(now - entry.since < MAX_IDLE_TIME, entry.lease.sender.is_closed()));
        let index = idle.iter().rposition(|entry| {
            entry.lease.destination.same_origin(destination) && &entry.lease.security == security
        })?;
        Some(idle.remove(index).lease)
    }

    pub(crate) fn release(&self, lease: Lease, now: Tick) {
        if lease.driver.is_none() || lease.sender.is_closed() { return; }
        let mut idle = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        idle.retain(|entry| crate::outbound_step::pool_entry_reusable(now - entry.since < MAX_IDLE_TIME, entry.lease.sender.is_closed()));
        if crate::outbound_step::pool_evict_oldest(idle.len(), MAX_IDLE_CONNECTIONS) { idle.remove(0); }
        idle.push(IdleConnection { since: now, lease });
    }

    pub(crate) async fn send(
        &self,
        destination: &Destination,
        security: &TransportSecurity,
        now: Tick,
        connect: impl Future<Output = Result<NetStream>>,
        mut request: Request<RequestBody>,
    ) -> Result<(Lease, Response<Incoming>)> {
        if let Some(mut lease) = self.take(destination, security, now)
            && drive(&mut lease.driver, lease.sender.ready()).await.is_ok()
        {
            let response = drive(&mut lease.driver, lease.sender.try_send_request(request)).await;
            match response {
                Ok(response) => return Ok((lease, response)),
                Err(mut error) => {
                    request = error.take_message().ok_or_else(|| transport_error(format!("HTTP request failed: {}", error.error())))?;
                }
            }
        }
        let stream = connect.await?;
        let (sender, driver) = http1::handshake(TokioIo::new(stream)).await
            .map_err(|error| transport_error(format!("HTTP handshake failed: {error}")))?;
        let mut lease = Lease {
            destination: destination.clone(), security: security.clone(), sender,
            driver: Some(Box::pin(driver)),
        };
        drive(&mut lease.driver, lease.sender.ready()).await
            .map_err(|error| transport_error(format!("HTTP connection closed: {error}")))?;
        let response = drive(&mut lease.driver, lease.sender.send_request(request)).await
            .map_err(|error| transport_error(format!("HTTP request failed: {error}")))?;
        Ok((lease, response))
    }
}

// The caller drives the protocol while writing a request or polling its response body.
// Dropping the exchange drops the lease and closes an unfinished connection.
async fn drive<T>(driver: &mut Option<Driver>, work: impl Future<Output = T>) -> T {
    let Some(connection) = driver.as_mut() else { return work.await };
    tokio::pin!(work);
    tokio::select! {
        biased;
        result = &mut work => result,
        _ = connection => {
            *driver = None;
            work.await
        }
    }
}
