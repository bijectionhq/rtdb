//! Renewal at `T_cert/3` and the expiry watcher (SPEC P6 failure row, O1).
//!
//! A certificate lives `T_cert` (24 h by default). Renewal starts a third of
//! the way in, plus a jitter of up to a twelfth of the lifetime, and retries
//! until it succeeds, backing off from `retry_floor` to `retry_ceiling` with up
//! to 50% jitter. Both jitters are seeded by the process key's digest, so a
//! pool started together does not renew together and a replay renews at the
//! same instants. If renewal still has not succeeded at two thirds of the
//! lifetime, the process is alarmed: the CA or the issuance function has been
//! unreachable for longer than P6's liveness assumption.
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

#[path = "jitter_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod jitter_step;

use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};

use parking_lot::Mutex;
use bijection_effects::{Monotonic, WallClock, WallTime, deadline_tick};
use tokio::{sync::watch, task::JoinHandle};

use crate::{IdentityPort, NodeIdentity, renewal_step::{self, Act, Life, Stage, Times}};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Policy {
    /// Time before expiry at which holdings are handed off.
    pub expiry_lead: Duration,
    /// Pause after the first failed renewal; each further failure doubles it.
    pub retry_floor: Duration,
    /// The longest pause between failed renewals.
    pub retry_ceiling: Duration,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            expiry_lead: Duration::from_secs(60 * 60),
            retry_floor: Duration::from_secs(60),
            retry_ceiling: Duration::from_secs(30 * 60),
        }
    }
}

impl Policy {
    /// The pause after the `failures`-th consecutive failed renewal: `retry_floor · 2^(failures−1)`, capped at
    /// `retry_ceiling`, less up to half of it by `spread`'s jitter for that attempt.
    fn retry_after(&self, failures: u32, spread: Spread) -> Duration {
        let longest = renewal_step::longest_pause(micros(self.retry_floor), micros(self.retry_ceiling), failures);
        let jitter = spread.portion(Duration::from_micros(jitter_step::retry_jitter(longest)), u64::from(failures));
        Duration::from_micros(renewal_step::shortened(longest, micros(jitter)))
    }
}

fn micros(duration: Duration) -> u64 {
    jitter_step::micros(duration.as_micros())
}

/// The process's own jitter, seeded by its key digest: fixed for the process's life and different per process.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Spread(u64);

impl Spread {
    fn of(identity: &NodeIdentity) -> Self {
        let [a, b, c, d, e, f, g, h, ..] = identity.key_digest();
        Self(u64::from_le_bytes([a, b, c, d, e, f, g, h]))
    }

    /// A portion of `span` in `[0, span)`, fixed for this process and `salt`.
    fn portion(self, span: Duration, salt: u64) -> Duration {
        // splitmix64 finalizer over the seed and the salt.
        let salted = jitter_step::salted(self.0, salt);
        let mixed = jitter_step::mix_second(jitter_step::mix_first(salted));
        let bits = jitter_step::fraction_bits(jitter_step::finalize(mixed));
        span.mul_f64(bits as f64 / (1u64 << 53) as f64)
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
        renewal_step::may_hold(match self {
            Standing::Serving { .. } => Stage::Serving,
            Standing::Overdue { .. } => Stage::Overdue,
            Standing::Expiring { .. } => Stage::Expiring,
            Standing::Expired => Stage::Expired,
        })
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
        let task = rtdb_effects::task::spawn(run(identity, port, policy, wall, monotonic, sender, hooks.clone(), stop_rx));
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

    fn life(self) -> Life {
        Life { not_before: self.not_before.as_micros(), not_after: self.not_after.as_micros() }
    }
}

fn instants(validity: Validity, policy: &Policy, spread: Spread) -> Times {
    let (not_before, not_after) = (validity.not_before.as_micros(), validity.not_after.as_micros());
    let quarter = Duration::from_micros(jitter_step::renewal_jitter(renewal_step::third_long(not_before, not_after)));
    renewal_step::instants(not_before, not_after, micros(policy.expiry_lead), micros(spread.portion(quarter, 0)))
}

fn standing(validity: Validity, policy: &Policy, now: WallTime, failing: bool) -> Standing {
    // The standing depends on the alarm and expiry instants alone, which no jitter moves.
    let times = instants(validity, policy, Spread(0));
    let not_after = validity.not_after_system;
    match renewal_step::stage(now.as_micros(), times, validity.not_after.as_micros(), failing) {
        Stage::Expired => Standing::Expired,
        Stage::Expiring => Standing::Expiring { not_after },
        Stage::Overdue => Standing::Overdue { not_after },
        Stage::Serving => Standing::Serving { not_after },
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
    let spread = Spread::of(&identity);
    let mut failures = 0u32;
    // The validity every consumer presents: the identity's once every hook has installed it.
    let mut presented = Validity::of(&identity);
    loop {
        if *stop.borrow() {
            return;
        }
        let now = wall.now();
        let current = standing(presented, &policy, now, jitter_step::is_failing(failures));
        sender.send_if_modified(|previous| {
            let changed = *previous != current;
            *previous = current;
            changed
        });
        let times = instants(presented, &policy, spread);
        let act = renewal_step::act(now.as_micros(), times, presented.life(), Validity::of(&identity).life());
        let until = match act {
            Act::Wait(until) => until,
            Act::Ask | Act::Install => {
                let renewed = if matches!(act, Act::Ask) { renew(&identity, port.as_ref(), now).await } else { Ok(()) };
                let installed = renewed.and_then(|()| install(&identity, &hooks));
                if installed.is_ok() {
                    presented = Validity::of(&identity);
                }
                let now = wall.now().as_micros();
                let times = instants(presented, &policy, spread);
                failures = renewal_step::failures_after(failures, installed.is_ok(), now, times.renew_at);
                report(&identity, failures, installed.err(), renewal_step::is_due(now, times.alarm_at));
                if !jitter_step::is_failing(failures) {
                    continue;
                }
                let retry = renewal_step::retry_at(now, micros(policy.retry_after(failures, spread)));
                renewal_step::wake_at(now, retry, times, presented.not_after.as_micros())
            }
        };
        let deadline = deadline_tick(wall.as_ref(), monotonic.as_ref(), WallTime::from_micros(until));
        tokio::select! {
            biased;
            _ = stop.changed() => return,
            _ = monotonic.sleep_until(deadline) => {}
        }
    }
}

/// Says how a renewal went. One without an error that still failed brought a chain that is due for renewal already: the old one
/// again, one under an issuer that is about to end, or one that a clock far ahead takes for old.
fn report(identity: &NodeIdentity, failures: u32, error: Option<rtdb_value::error::Anomaly>, overdue: bool) {
    let node = identity.node();
    let not_after = crate::node::unix_seconds(identity.not_after());
    if !jitter_step::is_failing(failures) {
        tracing::info!(%node, not_after, "renewed the node certificate");
        return;
    }
    let code = error.map_or("renewed-certificate-already-due", |error| error.code.name);
    if jitter_step::should_alarm(failures, overdue) {
        tracing::error!(%node, not_after, code, "node certificate renewal overdue by T_cert/3; the CA or issuance function gives no newer certificate");
    } else {
        tracing::warn!(%node, not_after, code, "node certificate renewal failed");
    }
}

/// Installs the renewed identity through every hook, each once.
fn install(identity: &NodeIdentity, hooks: &Hooks) -> rtdb_value::error::Result<()> {
    let hooks: Vec<InstallHook> = hooks.lock().clone();
    hooks.iter().try_for_each(|hook| hook(identity))
}

async fn renew(identity: &NodeIdentity, port: &dyn IdentityPort, now: WallTime) -> rtdb_value::error::Result<()> {
    let now = now.to_system_time().ok_or_else(|| rtdb_identity_records::subject::invalid("The certificate renewal clock is outside its supported range"))?;
    let certificate = port.renew(identity.key()).await?;
    identity.install(certificate, now)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Schedule {
        renew_at: WallTime,
        alarm_at: WallTime,
        expiring_at: WallTime,
    }

    fn schedule(validity: Validity, policy: &Policy, spread: Spread) -> Schedule {
        let times = instants(validity, policy, spread);
        Schedule {
            renew_at: WallTime::from_micros(times.renew_at),
            alarm_at: WallTime::from_micros(times.alarm_at),
            expiring_at: WallTime::from_micros(times.expiring_at),
        }
    }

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
            ..Policy::default()
        };
        let sched = schedule(validity, &policy, Spread(0));
        assert_eq!(sched.renew_at, start.saturating_add(Duration::from_secs(1_200)));
        assert_eq!(sched.alarm_at, start.saturating_add(Duration::from_secs(2_400)));
        assert_eq!(sched.expiring_at, start.saturating_add(Duration::from_secs(3_000)));

        assert!(matches!(standing(validity, &policy, start, false), Standing::Serving { .. }));
        assert!(matches!(standing(validity, &policy, sched.alarm_at, false), Standing::Serving { .. }));
        assert!(matches!(standing(validity, &policy, sched.alarm_at, true), Standing::Overdue { .. }));
        assert!(matches!(standing(validity, &policy, sched.expiring_at, true), Standing::Expiring { .. }));
        assert_eq!(standing(validity, &policy, end, true), Standing::Expired);
    }

    #[test]
    fn renewal_starts_within_its_jitter_window_and_before_the_alarm() {
        let start = WallTime::from_secs(1_700_000_000).unwrap();
        let end = start.saturating_add(Duration::from_secs(24 * 3_600));
        let validity = Validity { not_before: start, not_after: end, not_after_system: end.to_system_time().unwrap() };
        let policy = Policy::default();
        let window = (start.saturating_add(Duration::from_secs(8 * 3_600)), start.saturating_add(Duration::from_secs(10 * 3_600)));
        let mut instants = std::collections::BTreeSet::new();
        for seed in 0..64u64 {
            let spread = Spread(seed.wrapping_mul(0x0123_4567_89AB_CDEF));
            let sched = schedule(validity, &policy, spread);
            assert!(sched.renew_at >= window.0 && sched.renew_at < window.1, "renewal within [1/3, 5/12) of the lifetime");
            assert!(sched.renew_at < sched.alarm_at);
            assert_eq!(schedule(validity, &policy, spread).renew_at, sched.renew_at, "a process's jitter is fixed");
            instants.insert(sched.renew_at);
        }
        assert!(instants.len() > 32, "processes spread their renewals");
    }

    #[test]
    fn failed_renewals_back_off_to_the_ceiling_with_at_most_half_jitter() {
        let policy = Policy::default();
        let spread = Spread(42);
        for failures in 1..=12u32 {
            let base = (policy.retry_floor * 2u32.pow(failures - 1)).min(policy.retry_ceiling);
            let pause = policy.retry_after(failures, spread);
            assert!(pause <= base && pause >= base / 2, "failure {failures}: {pause:?} against {base:?}");
        }
        assert!(policy.retry_after(40, spread) <= policy.retry_ceiling);
        assert!(policy.retry_after(1, spread) >= policy.retry_floor / 2);
    }
}
