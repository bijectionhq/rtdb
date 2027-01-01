//! Carries the terminal revocations that Control recorded into the published grant roots, where the act that recorded one
//! could not: its process stopped, or the store failed between the two.

use tokio_util::sync::CancellationToken;

use rtdb_effects::HeldSince;

use super::*;
use rtdb_cell_registers::passes::{Due, Job, Unfinished, run_job};
use rtdb_cell_registers::passes::Ticks;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod revocation_carry_step;

const CARRY_EVERY: Duration = Duration::from_secs(60);
/// The carries that fail before an operator hears of it.
const CARRY_FAILS_FOR: Duration = Duration::from_secs(3 * 60);

const _: () = assert!(revocation_carry_step::tries_again_first(CARRY_EVERY.as_secs(), CARRY_FAILS_FOR.as_secs()));

struct RevocationCarry<'a> {
    plane: &'a ControlPlane,
    ticks: Ticks<'a>,
    /// What `failing` is reckoned from. It counts through a suspend of the host, and no change of the wall clock moves it.
    began: HeldSince,
    failing: Unfinished<()>,
}

impl Job for RevocationCarry<'_> {
    async fn due(&mut self) -> Due {
        self.ticks.tick().await;
        Due::Pass
    }

    async fn pass(&mut self) {
        let plane = self.plane;
        let failed = plane.carry_terminal_revocations().await.err();
        if let Some(error) = &failed {
            tracing::warn!(code = error.code.name, "Could not compare the recorded revocations with the grant roots, or not carry them");
        }
        let open = failed.iter().map(|_| ()).collect();
        let now = rtdb_cell_registers::timing::millis(self.began.elapsed(plane.dialer.monotonic()));
        for () in self.failing.left(&open, now) {
            let code = failed.as_ref().map_or("", |error| error.code.name);
            tracing::error!(target: "rtdb::incident", code,
                "The recorded revocations could not be carried into the grant roots for minutes. A revoked principal \
                 can go on until they are carried. It needs the store of Control's registers");
        }
    }
}

impl ControlPlane {
    /// Compares the revocations that Control recorded with the published grant roots every minute, and carries what the roots
    /// lack. Nothing is published where they lack nothing. Every control process does this, and the steps are safe side by side.
    /// Only a cell with an active authority epoch has the roots.
    pub async fn run_revocation_carry(&self, cancellation: CancellationToken) {
        let job = RevocationCarry {
            plane: self, ticks: Ticks::new(self.dialer.monotonic().as_ref(), CARRY_EVERY), began: HeldSince::now(self.dialer.monotonic()),
            failing: Unfinished::told_after(CARRY_FAILS_FOR),
        };
        run_job(job, cancellation.cancelled()).await;
    }
}
