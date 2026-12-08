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
//! chain (the keepers' transport, `KeeperTransport::renew`) registers an install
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
use rtdb_effects::{Monotonic, WallClock, WallTime, deadline_tick};
use tokio::{sync::watch, task::JoinHandle};

use crate::{IdentityPort, NodeIdentity};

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

/// The renewal Active Object. Dropping it signals shutdown and stops renewal.
pub struct Renewal {
    standing: watch::Receiver<Standing>,
    hooks: Hooks,
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl Drop for Renewal {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
        self.task.abort();
    }
}

impl Renewal {
    pub fn spawn(
        identity: NodeIdentity,
        port: Arc<dyn IdentityPort>,
        policy: Policy,
        wall: Arc<dyn WallClock>,
        monotonic: Arc<dyn Monotonic>,
    ) -> Self {
        let initial = standing(Validity::of(&identity), &policy, wall.now(), false);
        let (sender, standing) = watch::channel(initial);
        let (stop, stop_rx) = watch::channel(false);
        let hooks = Hooks::default();
        let task = tokio::spawn(run(identity, port, policy, wall, monotonic, sender, hooks.clone(), stop_rx));
        Self { standing, hooks, stop, task }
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

/// A chain's validity window in civil [`WallTime`], retaining the exact `not_after` `SystemTime` for [`Standing`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Validity {
    not_before: WallTime,
    not_after: WallTime,
    not_after_system: SystemTime,
}

impl Validity {
    fn of(identity: &NodeIdentity) -> Self {
        let not_after_system = identity.not_after();
        Self {
            not_before: WallTime::from_system_time(identity.not_before()),
            not_after: WallTime::from_system_time(not_after_system),
            not_after_system,
        }
    }
}

struct Schedule {
    renew_at: WallTime,
    alarm_at: WallTime,
    expiring_at: WallTime,
    not_after: WallTime,
    not_after_system: SystemTime,
}

fn schedule(validity: Validity, policy: &Policy) -> Schedule {
    let Validity { not_before, not_after, not_after_system } = validity;
    let third = not_after.saturating_duration_since(not_before) / 3;
    let two_thirds = not_before.saturating_add(third * 2);
    Schedule {
        renew_at: not_before.saturating_add(third),
        alarm_at: two_thirds,
        expiring_at: not_after
            .checked_sub(policy.expiry_lead)
            .unwrap_or(not_before)
            .max(two_thirds),
        not_after,
        not_after_system,
    }
}

fn standing(validity: Validity, policy: &Policy, now: WallTime, failing: bool) -> Standing {
    let schedule = schedule(validity, policy);
    let not_after = schedule.not_after_system;
    if now >= schedule.not_after {
        Standing::Expired
    } else if now >= schedule.expiring_at {
        Standing::Expiring { not_after }
    } else if failing && now >= schedule.alarm_at {
        Standing::Overdue { not_after }
    } else {
        Standing::Serving { not_after }
    }
}

async fn run(
    identity: NodeIdentity,
    port: Arc<dyn IdentityPort>,
    policy: Policy,
    wall: Arc<dyn WallClock>,
    monotonic: Arc<dyn Monotonic>,
    sender: watch::Sender<Standing>,
    hooks: Hooks,
    mut stop: watch::Receiver<bool>,
) {
    let mut failing = false;
    // The validity every consumer presents: the identity's once every hook
    // has installed it.
    let mut presented = Validity::of(&identity);
    loop {
        if *stop.borrow() {
            return;
        }
        let now = wall.now();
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
            let deadline = deadline_tick(wall.as_ref(), monotonic.as_ref(), next);
            tokio::select! {
                biased;
                _ = stop.changed() => return,
                _ = monotonic.sleep_until(deadline) => continue,
            }
        }
        // The identity may already hold a renewed chain that a hook failed to
        // install: then only the hooks are repeated.
        let renewed = if Validity::of(&identity) == presented {
            let now_sys = wall.now().to_system_time().unwrap_or(UNIX_EPOCH);
            renew(&identity, port.as_ref(), now_sys).await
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
                let now = wall.now();
                if now >= schedule.alarm_at {
                    tracing::error!(
                        node = %identity.node(),
                        not_after = crate::node::unix_seconds(schedule.not_after_system),
                        code = %error.code,
                        "node certificate renewal overdue by T_cert/3; the CA or issuance function is unreachable"
                    );
                } else {
                    tracing::warn!(node = %identity.node(), code = %error.code, "node certificate renewal failed");
                }
                let retry_at = now.saturating_add(policy.retry);
                let next = [retry_at, schedule.expiring_at, schedule.not_after]
                    .into_iter()
                    .filter(|at| *at > now)
                    .min()
                    .unwrap_or(retry_at);
                let deadline = deadline_tick(wall.as_ref(), monotonic.as_ref(), next);
                tokio::select! {
                    biased;
                    _ = stop.changed() => return,
                    _ = monotonic.sleep_until(deadline) => {}
                }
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
mod tests {
    use super::*;

    #[test]
    fn standing_transitions_across_schedule_boundaries_in_wall_time() {
        let start = WallTime::from_secs(1_700_000_000).unwrap();
        let end = start.saturating_add(Duration::from_secs(3_600));
        let validity = Validity {
            not_before: start,
            not_after: end,
            not_after_system: end.to_system_time().unwrap(),
        };
        let policy = Policy {
            expiry_lead: Duration::from_secs(600),
            retry: Duration::from_secs(30),
        };
        let sched = schedule(validity, &policy);
        assert_eq!(sched.renew_at, start.saturating_add(Duration::from_secs(1_200)));
        assert_eq!(sched.alarm_at, start.saturating_add(Duration::from_secs(2_400)));
        assert_eq!(sched.expiring_at, start.saturating_add(Duration::from_secs(3_000)));

        assert!(matches!(standing(validity, &policy, start, false), Standing::Serving { .. }));
        assert!(matches!(standing(validity, &policy, sched.alarm_at, false), Standing::Serving { .. }));
        assert!(matches!(standing(validity, &policy, sched.alarm_at, true), Standing::Overdue { .. }));
        assert!(matches!(standing(validity, &policy, sched.expiring_at, true), Standing::Expiring { .. }));
        assert_eq!(standing(validity, &policy, end, true), Standing::Expired);
    }
}
