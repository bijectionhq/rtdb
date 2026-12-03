//! The RT reconciler (`rtdb reconcile`, OD-SP10): two classes, `deadlines` and `drill`, each the same shape.
//!
//! observe (P4 reads) → a pure `plan` → acts from a declared effect set (R5), paced by one token bucket per class.
//! It never claims a `Writer` tenure, appends, trims, ends, removes or destroys: every act is a request a node or the
//! lifecycle handler may refuse, and every act is safe to run twice (R9), so replicas run without election.
//!
//! | Act | Why a duplicate is harmless |
//! | --- | --- |
//! | `Activate` | A node that holds `inc` answers `Accept`; otherwise the keepers admit one claim. An `Owed` item stays armed until the woken holder re-arms or clears it, so a wake that fails is fired again |
//! | `Lifecycle` | The handler re-runs from the name item's recorded state; every step is idempotent (R7) |
//! | `Dispose` | Disposal recomputes reachability and removes only what is unreachable; the node re-arms or clears the item conditionally on the version it read |
//! | `Destroy` | Read-only in storage (`collect_disposed`); the node re-arms or clears the item conditionally on the version it read |
//! | `Drill` | Read-only |

use std::sync::Arc;
use std::time::{Duration, Instant};

use rtdb_directory::names::Resolution;
use rtdb_directory::{DUE_BUCKETS, Domain, DueItem, DueKey, Millis, Obligation, Pool, Read, Table};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio_util::sync::CancellationToken;

use crate::agent::Residences;
use crate::candidates::{self, now_ms};
use crate::ingress::Ingress;
use crate::peer::{Answer, Dialer, Inc, Request};

/// Resumes a lifecycle operation from its recorded name state when its `due#…#lifecycle` item fires (R7, SPEC §5.7–5.12).
/// Implemented by the lifecycle lane; its only effects are name CAS writes and requests to nodes.
#[async_trait::async_trait]
pub trait LifecycleHandler: Send + Sync {
    async fn resume(&self, key: &DueKey, item: &DueItem, acts: &dyn Acts) -> Result<()>;
}

/// The effects a reconciler class may cause, all as requests.
#[async_trait::async_trait]
pub trait Acts: Send + Sync {
    /// `activate(inc)` in `pool` without a client.
    async fn activate(&self, pool: &Pool, inc: Inc) -> Result<()>;
    /// Asks a node of `pool` to dispose of the ended `inc`: disposal recomputes reachability before removing anything.
    async fn dispose(&self, pool: &Pool, inc: Inc) -> Result<()>;
    /// Asks a node of `pool` to settle `inc`'s `destroy` item. It never disposes: a destroy item may name a live
    /// incarnation.
    async fn destroy(&self, pool: &Pool, inc: Inc) -> Result<()>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class { Deadlines, Drill }

/// The declared effect set of the RT reconciler.
#[derive(Clone, Debug)]
pub enum Act {
    Activate { pool: Pool, inc: Inc },
    Lifecycle { key: DueKey, item: DueItem },
    Dispose { pool: Pool, inc: Inc },
    Destroy { pool: Pool, inc: Inc },
    Drill { inc: Inc },
}

/// What one pass observed: due items, and the incarnations the drill may sample.
#[derive(Clone, Debug, Default)]
pub struct Observed { pub due: Vec<(DueKey, DueItem)>, pub drillable: Vec<Inc> }

/// The pure plan: which acts a pass takes for what it observed.
pub fn plan(class: Class, observed: &Observed, now: Millis, drill_sample: usize) -> Vec<Act> {
    match class {
        Class::Deadlines => observed.due.iter().filter(|(_, item)| item.due_at <= now).map(|(key, item)| {
            let inc = Inc(key.inc.0);
            match &item.obligation {
                Obligation::Lifecycle { .. } => Act::Lifecycle { key: key.clone(), item: item.clone() },
                Obligation::Dispose { pool } => Act::Dispose { pool: pool.clone(), inc },
                // Never `Dispose`: a destroy item does not say its incarnation has ended.
                Obligation::Destroy { pool, .. } => Act::Destroy { pool: pool.clone(), inc },
                // Every other obligation (detach, erase pull, flush, erase, and the four `Owed` reasons a parked
                // database's storage hands back) wakes the database; its holder runs the obligation and re-arms or
                // clears the item.
                Obligation::Detach { pool } | Obligation::ErasePull { pool, .. } | Obligation::Flush { pool }
                | Obligation::Erase { pool } | Obligation::Owed { pool, .. } => Act::Activate { pool: pool.clone(), inc },
            }
        }).collect(),
        Class::Drill => {
            let mut drillable: Vec<Inc> = observed.drillable.clone();
            // A deterministic rotation: each ten-minute window starts at a different database.
            let window = now.div_euclid(600_000).to_string();
            drillable.sort_by_key(|inc| rtdb_affinity::score(&window, &crate::peer::catalog_name(*inc)));
            drillable.into_iter().take(drill_sample).map(|inc| Act::Drill { inc }).collect()
        }
    }
}
/// One token bucket per class: `rate` acts per second, bursting to `burst`.
pub struct TokenBucket { rate: f64, burst: f64, tokens: f64, at: Instant }

impl TokenBucket {
    pub fn new(rate: f64, burst: f64) -> Self { Self { rate: rate.max(0.001), burst: burst.max(1.0), tokens: burst.max(1.0), at: Instant::now() } }

    pub async fn take(&mut self) {
        loop {
            let now = Instant::now();
            self.tokens = (self.tokens + now.duration_since(self.at).as_secs_f64() * self.rate).min(self.burst);
            self.at = now;
            if self.tokens >= 1.0 { self.tokens -= 1.0; return; }
            tokio::time::sleep(Duration::from_secs_f64((1.0 - self.tokens) / self.rate)).await;
        }
    }
}

#[derive(Clone, Debug)]
pub struct ReconcileSettings {
    /// The storage domains whose due items this replica fires.
    pub domains: Vec<Domain>,
    /// The names the restore drill samples from. The table has no scan, so the drill's population is declared.
    pub drill_names: Vec<String>,
    pub deadlines_every: Duration,
    pub deadlines_per_second: f64,
    pub deadlines_batch: usize,
    pub drill_every: Duration,
    pub drill_per_second: f64,
    pub drill_sample: usize,
}

impl Default for ReconcileSettings {
    fn default() -> Self {
        Self {
            domains: Vec::new(), drill_names: Vec::new(),
            deadlines_every: Duration::from_secs(1), deadlines_per_second: 50.0, deadlines_batch: 256,
            drill_every: Duration::from_secs(600), drill_per_second: 0.1, drill_sample: 1,
        }
    }
}

/// The acts, carried out as requests: activation through the same walk ingress uses, disposal on a ranked pool node.
pub struct RequestActs { pub ingress: Arc<Ingress>, pub table: Arc<dyn Table>, pub dialer: Dialer }

#[async_trait::async_trait]
impl Acts for RequestActs {
    async fn activate(&self, pool: &Pool, inc: Inc) -> Result<()> {
        self.ingress.wake(pool, inc).await.map(|_| ())
    }

    async fn dispose(&self, pool: &Pool, inc: Inc) -> Result<()> {
        self.on_pool_node(pool, inc, Request::Dispose { inc }).await
    }

    async fn destroy(&self, pool: &Pool, inc: Inc) -> Result<()> {
        self.on_pool_node(pool, inc, Request::Destroy { inc }).await
    }
}

impl RequestActs {
    /// Sends `request` to the first of `inc`'s three best-ranked nodes of `pool` that answers `Done`.
    async fn on_pool_node(&self, pool: &Pool, inc: Inc, request: Request) -> Result<()> {
        let members = candidates::members(self.table.as_ref(), pool, Read::Eventual).await?;
        let mut failure = None;
        for member in candidates::rank(inc, &members, now_ms(), None).into_iter().take(3) {
            match self.dialer.request(&member.item.addr, &request).await {
                Ok((Answer::Done, ..)) => return Ok(()),
                Ok((Answer::Refused { code, message }, ..)) => failure = Some(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
                Ok(_) => {}
                Err(error) => failure = Some(error),
            }
        }
        Err(failure.unwrap_or_else(|| Anomaly::new(
            AnomalyCategory::Unavailable, crate::ingress::NO_NODE, format!("No node of {} took the disposal", pool.as_str()),
        )))
    }
}

pub struct Reconciler {
    pub table: Arc<dyn Table>,
    pub acts: Arc<dyn Acts>,
    pub lifecycle: Arc<dyn LifecycleHandler>,
    /// The scratch installs the drill runs; `None` turns the drill class off.
    pub drill: Option<Arc<dyn Residences>>,
    pub settings: ReconcileSettings,
}

impl Reconciler {
    pub async fn run(self: Arc<Self>, cancellation: CancellationToken) -> Result<()> {
        tokio::join!(
            Arc::clone(&self).run_class(Class::Deadlines, cancellation.clone()),
            Arc::clone(&self).run_class(Class::Drill, cancellation),
        );
        Ok(())
    }

    async fn run_class(self: Arc<Self>, class: Class, cancellation: CancellationToken) {
        let (every, rate) = match class {
            Class::Deadlines => (self.settings.deadlines_every, self.settings.deadlines_per_second),
            Class::Drill if self.drill.is_some() => (self.settings.drill_every, self.settings.drill_per_second),
            Class::Drill => return,
        };
        let mut bucket = TokenBucket::new(rate, rate.max(1.0));
        loop {
            let observed = self.observe(class).await;
            for act in plan(class, &observed, now_ms(), self.settings.drill_sample) {
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = bucket.take() => {}
                }
                if let Err(error) = self.act(&act).await {
                    // A failed act is observed again next pass; nothing here retries it.
                    let alarm = matches!(act, Act::Drill { .. });
                    if alarm {
                        tracing::error!(target: "rtdb_multi::reconcile", class = ?class, act = ?act, code = %error.code, "Restore drill failed");
                    } else {
                        tracing::warn!(target: "rtdb_multi::reconcile", class = ?class, act = ?act, code = %error.code, "Reconciler act failed");
                    }
                }
            }
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = tokio::time::sleep(every) => {}
            }
        }
    }

    async fn observe(&self, class: Class) -> Observed {
        let mut observed = Observed::default();
        let now = now_ms();
        match class {
            Class::Deadlines => for domain in &self.settings.domains {
                for bucket in 0..DUE_BUCKETS {
                    match self.table.query_due(domain, bucket, now, self.settings.deadlines_batch).await {
                        Ok(due) => observed.due.extend(due.into_iter().map(|(key, item)| (key, item.value))),
                        Err(error) => tracing::warn!(domain = %domain.as_str(), bucket, code = %error.code, "Could not read due deadlines"),
                    }
                }
            },
            Class::Drill => for name in &self.settings.drill_names {
                match self.table.name(name, Read::Eventual).await {
                    Ok(Some(item)) => if let Resolution::Serve { inc, .. } = item.value.resolve() { observed.drillable.push(Inc(inc.0)) },
                    Ok(None) => {}
                    Err(error) => tracing::warn!(name = %name, code = %error.code, "Could not read a drill name"),
                }
            },
        }
        observed
    }

    async fn act(&self, act: &Act) -> Result<()> {
        match act {
            Act::Activate { pool, inc } => self.acts.activate(pool, *inc).await,
            Act::Lifecycle { key, item } => self.lifecycle.resume(key, item, self.acts.as_ref()).await,
            Act::Dispose { pool, inc } => self.acts.dispose(pool, *inc).await,
            Act::Destroy { pool, inc } => self.acts.destroy(pool, *inc).await,
            Act::Drill { inc } => {
                let residences = self.drill.as_ref().expect("the drill class runs only with scratch installs");
                // The scratch install never claims or appends: it proves the retained root still installs.
                let mut scratch = residences.scratch(*inc).await?;
                scratch.open_from_root().await.map(|_| ())
            }
        }
    }
}
