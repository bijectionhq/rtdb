//! Renewal at `T_cert/3` and the expiry watcher (SPEC P6 failure row, O1).
//!
//! A certificate lives `T_cert` (24 h by default). Renewal starts a third of
//! the way in and retries until it succeeds. If it still has not succeeded a
//! further `T_cert/3` later, the process is alarmed: the CA or the issuance
//! function has been unreachable for longer than P6's liveness assumption.
//! `expiry_lead` before expiry the watcher tells the agent to hand off its
//! holdings, in order, while the certificate still admits it to keepers. A
//! certificate error never ends a writer epoch; an expired certificate only stops
//! new connections, so handing off first is what keeps failover immediate.
//!
//! A renewal is in place, over the same key. Every consumer that copied the
//! chain (the keepers' transport, `LogkeeperLogs::renew`) registers an install
//! hook with [`Renewal::on_renew`]; a renewal counts only once every hook has
//! installed the new chain, so no node hands off because of a renewal. The
//! standing follows the validity every consumer presents: while a hook keeps
//! failing, it is the old chain's, and the hand-off before its expiry is the
//! fallback.

use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use parking_lot::Mutex;
use tokio::{sync::watch, task::JoinHandle};

use crate::{IdentityPort, NodeIdentity};

/// The process clock. The simulator supplies its own.
pub trait Clock: Send + Sync {
    fn now(&self) -> SystemTime;

    fn unix_millis(&self) -> i64 {
        self.now().duration_since(UNIX_EPOCH).map(|elapsed| elapsed.as_millis() as i64).unwrap_or(0)
    }
}

impl Clock for &dyn rtdb_budget::runtime::HostClock {
    fn now(&self) -> SystemTime { self.wall_now() }
}

pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Policy {
    /// Time before expiry at which holdings are handed off.
    pub expiry_lead: Duration,
    /// Pause between failed renewals.
    pub retry: Duration,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            expiry_lead: Duration::from_secs(60 * 60),
            retry: Duration::from_secs(30),
        }
    }
}

/// What the agent should do with its holdings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Standing {
    /// Serve. Renewal is on schedule.
    Serving { not_after: SystemTime },
    /// Serve, but renewal has failed for longer than `T_cert/3`. Alarmed.
    Overdue { not_after: SystemTime },
    /// Hand off every holding now and claim nothing new
    /// until the standing returns to `Serving`.
    Expiring { not_after: SystemTime },
    /// The certificate has expired. Keepers refuse new connections.
    Expired,
}

impl Standing {
    pub fn may_hold(self) -> bool {
        matches!(self, Standing::Serving { .. } | Standing::Overdue { .. })
    }
}

/// Installs a renewed identity into one consumer that copied the chain, such
/// as the keepers' transport. It must keep the key and the names, and be
/// idempotent: a failed renewal repeats every hook.
pub type InstallHook = Arc<dyn Fn(&NodeIdentity) -> rtdb_value::error::Result<()> + Send + Sync>;

type Hooks = Arc<Mutex<Vec<InstallHook>>>;

/// The renewal task. Dropping it stops renewal.
pub struct Renewal {
    standing: watch::Receiver<Standing>,
    hooks: Hooks,
    task: JoinHandle<()>,
}

impl Drop for Renewal {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Renewal {
    pub fn spawn(
        identity: NodeIdentity,
        port: Arc<dyn IdentityPort>,
        policy: Policy,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let initial = standing(Validity::of(&identity), &policy, clock.now(), false);
        let (sender, standing) = watch::channel(initial);
        let hooks = Hooks::default();
        let task = tokio::spawn(run(identity, port, policy, clock, sender, hooks.clone()));
        Self { standing, hooks, task }
    }

    /// Registers a consumer built from the identity as it stands now. Every
    /// later renewal installs the renewed identity through `hook` before it
    /// counts; while `hook` fails the renewal is retried and the standing
    /// stays on the chain the consumer still presents.
    pub fn on_renew(&self, hook: InstallHook) {
        self.hooks.lock().push(hook);
    }

    /// The node watches this and moves its holdings on `Expiring`.
    pub fn standing(&self) -> watch::Receiver<Standing> {
        self.standing.clone()
    }
}

/// A chain's validity window.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Validity {
    not_before: SystemTime,
    not_after: SystemTime,
}

impl Validity {
    fn of(identity: &NodeIdentity) -> Self {
        Self { not_before: identity.not_before(), not_after: identity.not_after() }
    }
}

struct Schedule {
    renew_at: SystemTime,
    alarm_at: SystemTime,
    expiring_at: SystemTime,
    not_after: SystemTime,
}

fn schedule(validity: Validity, policy: &Policy) -> Schedule {
    let Validity { not_before, not_after } = validity;
    let third = not_after
        .duration_since(not_before)
        .unwrap_or_default()
        / 3;
    Schedule {
        renew_at: not_before + third,
        alarm_at: not_before + third * 2,
        expiring_at: not_after
            .checked_sub(policy.expiry_lead)
            .unwrap_or(not_before)
            .max(not_before + third * 2),
        not_after,
    }
}

fn standing(validity: Validity, policy: &Policy, now: SystemTime, failing: bool) -> Standing {
    let schedule = schedule(validity, policy);
    let not_after = schedule.not_after;
    if now >= not_after {
        Standing::Expired
    } else if now >= schedule.expiring_at {
        Standing::Expiring { not_after }
    } else if failing && now >= schedule.alarm_at {
        Standing::Overdue { not_after }
    } else {
        Standing::Serving { not_after }
    }
}

fn until(now: SystemTime, at: SystemTime) -> Duration {
    at.duration_since(now).unwrap_or_default()
}

async fn run(
    identity: NodeIdentity,
    port: Arc<dyn IdentityPort>,
    policy: Policy,
    clock: Arc<dyn Clock>,
    sender: watch::Sender<Standing>,
    hooks: Hooks,
) {
    let mut failing = false;
    // The validity every consumer presents: the identity's once every hook
    // has installed it.
    let mut presented = Validity::of(&identity);
    loop {
        let now = clock.now();
        let current = standing(presented, &policy, now, failing);
        sender.send_if_modified(|previous| {
            let changed = *previous != current;
            *previous = current;
            changed
        });
        let schedule = schedule(presented, &policy);
        if now < schedule.renew_at {
            let next = [schedule.renew_at, schedule.expiring_at, schedule.not_after]
                .into_iter()
                .filter(|at| *at > now)
                .min()
                .unwrap_or(schedule.renew_at);
            tokio::time::sleep(until(now, next)).await;
            continue;
        }
        // The identity may already hold a renewed chain that a hook failed to
        // install: then only the hooks are repeated.
        let renewed = if Validity::of(&identity) == presented {
            renew(&identity, port.as_ref(), clock.now()).await
        } else {
            Ok(())
        };
        match renewed.and_then(|()| install(&identity, &hooks)) {
            Ok(()) => {
                failing = false;
                presented = Validity::of(&identity);
                tracing::info!(
                    node = %identity.node(),
                    not_after = crate::node::unix_seconds(identity.not_after()),
                    "renewed the node certificate"
                );
            }
            Err(error) => {
                failing = true;
                let now = clock.now();
                if now >= schedule.alarm_at {
                    tracing::error!(
                        node = %identity.node(),
                        not_after = crate::node::unix_seconds(schedule.not_after),
                        code = %error.code,
                        "node certificate renewal overdue by T_cert/3; the CA or issuance function is unreachable"
                    );
                } else {
                    tracing::warn!(node = %identity.node(), code = %error.code, "node certificate renewal failed");
                }
                let next = [now + policy.retry, schedule.expiring_at, schedule.not_after]
                    .into_iter()
                    .filter(|at| *at > now)
                    .min()
                    .unwrap_or(now + policy.retry);
                tokio::time::sleep(until(now, next)).await;
            }
        }
    }
}

/// Installs the renewed identity through every hook, each once.
fn install(identity: &NodeIdentity, hooks: &Hooks) -> rtdb_value::error::Result<()> {
    let hooks: Vec<InstallHook> = hooks.lock().clone();
    hooks.iter().try_for_each(|hook| hook(identity))
}

async fn renew(identity: &NodeIdentity, port: &dyn IdentityPort, now: SystemTime) -> rtdb_value::error::Result<()> {
    let certificate = port.renew(identity.key()).await?;
    identity.install(certificate, now)
}

#[cfg(test)]
mod register_time_tests {
    use super::{Clock, Duration, SystemTime, UNIX_EPOCH};

    struct FixedTime(SystemTime);

    impl Clock for FixedTime {
        fn now(&self) -> SystemTime { self.0 }
    }

    #[test]
    fn register_time_truncates_to_milliseconds_and_clamps_at_the_epoch() {
        assert_eq!(FixedTime(UNIX_EPOCH + Duration::from_micros(1_234)).unix_millis(), 1);
        assert_eq!(FixedTime(UNIX_EPOCH - Duration::from_secs(1)).unix_millis(), 0);
    }
}
