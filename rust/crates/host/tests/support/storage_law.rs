//! The storage-side laws the host simulations observe, as executable oracles.
//!
//! Each function judges one law over what a simulation observed, carries the law's name, and a [`Violation`] names
//! the law and the `spec/rtdb.allium` guarantee it states. `history_law.rs` judges the client-visible history; this
//! module judges what reclamation, erasure, the resource envelopes, a declared loss and the publication keyrings did
//! to storage, and what the three shared Logkeeper primitives promise of every run: Settlement never retracts and
//! raises one incident per revocation, a Fold read does not depend on its hot/cold split, and a WitnessedTime verdict
//! is sound against true time and never retracts, and a Lease (a WitnessedTime fence with a Settlement end) is used only
//! before its fence and ended only after it, whatever the host clock read. Each oracle with a Lean statement transliterates one oracle of
//! `verification/rtdb/RTDB/System/Sim/Oracles/Primitives.lean` and decides through the Logkeeper rule it cites, never
//! a private copy. `verification/rtdb/TRACE.md` § Simulation oracles maps every oracle to its law and back, and says
//! where each oracle is weaker than its law.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use {logkeeper_law::{
    DeadlineVerdict, Stamp, arm_deadline, claim_survives_loss, judge_witness, meet_ceiling, meet_floor, lease_holds_us,
    rate_max_elapsed_us, stamp, witness_before, witness_passed,
}, logkeeper_primitives::{Observed, Verdict as Settled, observe_verdict}};

/// One law a storage oracle checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Law {
    /// Every stored object is accounted for by an upload tag, a retirement record or a reachable root, so a later
    /// collection pass can delete it once no live claim retains it.
    ReclamationProgress,
    /// A declared loss's successor holds the lost history exactly through the certified cut.
    DeclaredLoss,
    /// No physical erase step reports its keeper-witnessed deadline missed.
    PhysicalErasure,
    /// Admitted bytes stay within the declared memory envelope.
    BoundedResources,
    /// A keyring names an object only where the stored unit was sealed under that keyring.
    PublicationNamesOnlyWhatItSealed,
    /// A keyring once retired never reads live again.
    RetiredKeyringStaysRetired,
    /// A settled claim's verdict rises in the information order and never retracts, and every revocation of a decided
    /// claim raises exactly one incident.
    Settlement,
    /// A read of one section at one cut answers the same through every hot/cold split, before and after offload.
    SplitReads,
    /// A deadline verdict is the shipped rule, sound against true time, and a `Past` verdict of one witness never
    /// retracts.
    WitnessedTime,
    /// Collection at quiescence, past every lease, reaches a pass that deletes nothing and owes nothing.
    ReclamationLiveness,
    /// A lease is used only on a witness that judges its fence not yet reached (forgotten across a reboot), and before
    /// the fence in true time; it ends only once a witness judges the fence passed, at or after it in true time; it keeps
    /// its first fence and is never used once ended. No host clock reading decides.
    Lease,
}

impl Law {
    /// The statement the oracle checks: a Lean declaration where one states it, else the `spec/rtdb.allium` clause.
    pub fn law(self) -> &'static str {
        match self {
            Self::ReclamationProgress => "spec/rtdb.allium ReclamationProgress (liveness; no Lean eventual-deletion theorem exists)",
            Self::DeclaredLoss => {
                "RTDB.System.Sim.survivingPrefix (Logkeeper.Settlement.Frontier.survives_iff; spec/rtdb.allium DeclaredLoss, its succession and drain clauses)"
            }
            Self::PhysicalErasure => "spec/rtdb.allium PhysicalErasure (the deadline verdict, rtdb_reclaim::physical::judge_deadline)",
            Self::BoundedResources => "spec/rtdb.allium BoundedResources (for e in CapacityEnvelope: e.admitted <= e.declared)",
            Self::PublicationNamesOnlyWhatItSealed => "RTDB.Erase.KeyringProvenance.publication_names_only_what_it_sealed",
            Self::RetiredKeyringStaysRetired => "RTDB.Erase.KeyringProvenance.retired_keyring_stays_retired",
            Self::Settlement => {
                "RTDB.System.Sim.settlementWatch (Logkeeper.Settlement.Writer.lines_mono, Writer.incident_once; logkeeper_primitives::observe_verdict)"
            }
            Self::SplitReads => "RTDB.System.Sim.splitReads (RTDB.System.Sim.split_invariant, Logkeeper.Fold.Fold.read_split, offload_preserves)",
            Self::WitnessedTime => {
                "RTDB.System.Sim.timeWatch (Logkeeper.WitnessedTime.passed_true_at_decision, BeforeSound, passed_run_monotone, Stamp.cutoff_not_early; logkeeper_law::judge_witness, stamp)"
            }
            Self::ReclamationLiveness => "RTDB.System.Sim.reclaimed (spec/rtdb.allium ReclamationProgress, liveness under X-17 and X-20)",
            Self::Lease => {
                "RTDB.System.Sim.leaseWatch (Logkeeper.Lease.use_precedes_end, monotonic_use_precedes_end, renew_keeps_first, ended_not_usable; Logkeeper.WitnessedTime.host_clock_inert, slow_clock_does_not_extend_service, reboot_invalidates_lease; logkeeper_law::witness_before, witness_passed, rate_max_elapsed_us)"
            }
        }
    }

    /// The `spec/rtdb.allium` system guarantee the law states or refines.
    pub fn guarantee(self) -> &'static str {
        match self {
            Self::ReclamationProgress | Self::ReclamationLiveness => "ReclamationProgress",
            Self::DeclaredLoss => "DeclaredLoss",
            Self::Settlement => "DefiniteOutcome, PhysicalErasure",
            Self::SplitReads => "ReferenceAnswer, ExactCut",
            Self::WitnessedTime => "PhysicalErasure, ServiceProgress",
            Self::Lease => "SerialHistory, PhysicalErasure",
            Self::PhysicalErasure | Self::RetiredKeyringStaysRetired => "PhysicalErasure",
            Self::BoundedResources => "BoundedResources",
            Self::PublicationNamesOnlyWhatItSealed => "RetentionSafety, PhysicalErasure",
        }
    }
}

/// A law the observations violate, with the evidence.
#[derive(Debug)]
pub struct Violation {
    pub law: Law,
    pub detail: String,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (spec/rtdb.allium {}): {}", self.law.law(), self.law.guarantee(), self.detail)
    }
}

pub type Verdict = Result<(), Violation>;

fn violated(law: Law, detail: String) -> Verdict {
    Err(Violation { law, detail })
}

/// The collection audit of one database at quiescence: `rtdb_erasure::Audit` as the oracle reads it.
pub struct CollectionAudit {
    /// Stored objects no upload tag, retirement record, unrooted entry or reachable root accounts for.
    pub strays: Vec<String>,
    /// Whether the audit could read every member's collection state. It names no stray while it cannot.
    pub readable: bool,
}

/// `ReclamationProgress`, the half a quiescent audit can observe: every stored object is accounted for, so the
/// collector holds what it needs to delete it once no live claim retains it. A stray is never deleted, since collection
/// deletes only what a tag, a record or an unreached root names. That accounted objects are in fact deleted later is
/// the liveness half, which this oracle does not observe.
pub fn reclamation_progress(audit: &CollectionAudit) -> Verdict {
    if !audit.readable {
        return Ok(());
    }
    match audit.strays.first() {
        None => Ok(()),
        Some(first) => violated(
            Law::ReclamationProgress,
            format!("{} stored objects are accounted for by no tag, record or root, first {first}", audit.strays.len()),
        ),
    }
}

/// One acknowledged write of a declared-loss history: its key, the value it wrote and the log position it committed at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LossWrite {
    pub key: i64,
    pub value: String,
    pub position: u64,
}

/// What a declared loss left: the lost database, its successor, the certified cut the declaration answered (the loss
/// frontier), the writes the lost database acknowledged, the rows the successor serves, and the rows the lost database
/// answered a read with after the successor had served, if it answered one.
pub struct DeclaredLossObservation<'a> {
    pub lost: u128,
    pub successor: u128,
    pub cut: u64,
    pub acknowledged: &'a [LossWrite],
    pub successor_rows: &'a BTreeMap<i64, String>,
    pub lost_answered_after: Option<&'a BTreeMap<i64, String>>,
}

/// `DeclaredLoss` (`RTDB.System.Sim.survivingPrefix`): the successor is a new database id, its history is the lost
/// prefix through the frontier (`Logkeeper.Settlement.Frontier.survives_iff`: a write at `p` survives iff `p <= cut`),
/// nothing acknowledged above the cut and nothing no client wrote is served, and the lost database answers no read once
/// its successor has served (the drain clause: `s.lost_holder_lease_reads` precede `s.successor_serves_at`).
/// `s.cut <= s.loss.segment.lost_end` is not observed: the harness does not read the lost segment's end.
pub fn declared_loss(observed: &DeclaredLossObservation<'_>) -> Verdict {
    if observed.successor == observed.lost {
        return violated(Law::DeclaredLoss, format!("the successor reuses the lost database id {:032x}", observed.lost));
    }
    if let Some(rows) = observed.lost_answered_after {
        return violated(
            Law::DeclaredLoss,
            format!("the lost database {:032x} answered {rows:?} after its successor served", observed.lost),
        );
    }
    let by_key: BTreeMap<i64, &LossWrite> = observed.acknowledged.iter().map(|write| (write.key, write)).collect();
    for write in observed.acknowledged.iter().filter(|write| write.position <= observed.cut) {
        if observed.successor_rows.get(&write.key) != Some(&write.value) {
            return violated(
                Law::DeclaredLoss,
                format!(
                    "write {write:?} lies at or below the cut {} yet the successor serves {:?}",
                    observed.cut,
                    observed.successor_rows.get(&write.key)
                ),
            );
        }
    }
    for (key, value) in observed.successor_rows {
        match by_key.get(key) {
            Some(write) if write.position > observed.cut => {
                return violated(
                    Law::DeclaredLoss,
                    format!("the successor serves {key} = {value:?}, written at {} above the cut {}", write.position, observed.cut),
                );
            }
            Some(write) if write.value != *value => {
                return violated(Law::DeclaredLoss, format!("the successor serves {key} = {value:?}, but {write:?} wrote it"));
            }
            Some(_) => {}
            None => return violated(Law::DeclaredLoss, format!("the successor serves {key} = {value:?}, which no client wrote")),
        }
    }
    Ok(())
}

/// One erasure incident as the cell's incident sink recorded it: its metric name and detail.
pub struct ErasureIncident<'a> {
    pub kind: &'a str,
    pub detail: &'a str,
}

/// `PhysicalErasure`, the deadline verdict: no erase step reports that its keeper-witnessed bound passed the legal
/// deadline before its punctures landed, that a live database reached a condemned file past it, or that a dropped
/// segment, held frames or held images outlived it. `late` names the incident metrics that report a missed deadline;
/// the others (an unjudged landing, a lost page, a contended pass) report missing witnesses or premises, not a breach.
pub fn physical_erasure_deadlines(incidents: &[ErasureIncident<'_>], late: &[&str]) -> Verdict {
    match incidents.iter().find(|incident| late.contains(&incident.kind)) {
        None => Ok(()),
        Some(incident) => violated(
            Law::PhysicalErasure,
            format!("erasure reported {}: {}", incident.kind, incident.detail),
        ),
    }
}

/// `BoundedResources`, the envelope clause for one declared memory envelope: its peak admitted bytes never exceed its
/// declared limit. Disk spill, derivation work, fork-filter ranges, census entries and batch sizes are not observed,
/// and neither is the refusal clause.
pub fn bounded_resources(envelope: &str, peak_admitted: usize, declared: usize) -> Verdict {
    if peak_admitted > declared {
        return violated(
            Law::BoundedResources,
            format!("envelope {envelope} admitted {peak_admitted} bytes over its declared {declared}"),
        );
    }
    Ok(())
}

/// What one sample of the key home and the store showed: every keyring the run has met, with the names it records
/// (`None` where the key home holds no such keyring, before it is created and once it is retired), and the keyring
/// that sealed each stored unit, by the unit's name.
#[derive(Clone, Debug, Default)]
pub struct KeyringSample {
    pub label: String,
    pub names: BTreeMap<String, Option<BTreeSet<String>>>,
    pub sealed_by: BTreeMap<String, String>,
}

impl KeyringSample {
    /// An unreadable key home supplies no observation, distinct from a successful read of no keyring.
    pub async fn read_ring(
        &mut self, keys: &rtdb_keys::keyrings::UnitKeyrings, ring: rtdb_keys::names::KeyringId,
    ) -> rtdb_blob::error::Result<()> {
        let names = keys.named_objects(ring).await?;
        self.names.insert(format!("{ring:?}"), names.map(|names| names.into_values().collect()));
        Ok(())
    }

    pub fn multiple_live_sealers(&self) -> bool {
        self.sealed_by.values().filter(|ring| self.names.get(*ring).is_some_and(Option::is_some))
            .collect::<BTreeSet<_>>().len() >= 2
    }
}

/// The keyring observations of one run, judged step by step between consecutive samples.
#[derive(Default)]
pub struct KeyringWatch {
    previous: Option<KeyringSample>,
    /// Missing entries were never observed live. A missed read preserves the last successful observation.
    rings: BTreeMap<String, RingObservation>,
}

enum RingObservation {
    Live,
    Retired(String),
}

impl KeyringWatch {
    /// Judges `sample` against the samples before it.
    pub fn observe(&mut self, sample: KeyringSample) -> Verdict {
        let checked = self.names_only_what_it_sealed(&sample).and_then(|()| self.retired_stays_retired(&sample));
        self.previous = Some(sample);
        checked
    }

    /// `publication_names_only_what_it_sealed` (`NamesOnlySealed s t`): every name a keyring records now and did not
    /// record at the previous sample is of a unit sealed under that keyring. The law is per step and a sample spans
    /// many, so the oracle judges only units stored under one keyring at both samples: one the interval deleted and
    /// re-stored under another keyring after it was named is not judged, and neither is one named and deleted
    /// between two samples.
    fn names_only_what_it_sealed(&self, sample: &KeyringSample) -> Verdict {
        let Some(previous) = &self.previous else { return Ok(()) };
        for (ring, names) in &sample.names {
            let Some(names) = names else { continue };
            let before = previous.names.get(ring).and_then(Option::as_ref);
            for name in names.iter().filter(|name| !before.is_some_and(|before| before.contains(*name))) {
                if let Some(sealer) = sample.sealed_by.get(name)
                    && sealer != ring
                    && previous.sealed_by.get(name) == Some(sealer)
                {
                    return violated(
                        Law::PublicationNamesOnlyWhatItSealed,
                        format!("[{}] keyring {ring} newly names {name}, which keyring {sealer} sealed", sample.label),
                    );
                }
            }
        }
        Ok(())
    }

    /// `retired_keyring_stays_retired`: a keyring read live and then absent is retired, and no later sample reads it
    /// live. Retirement within one sample interval is not observed.
    fn retired_stays_retired(&mut self, sample: &KeyringSample) -> Verdict {
        for (ring, names) in &sample.names {
            match (names, self.rings.get(ring)) {
                (Some(_), Some(RingObservation::Retired(at))) => {
                    return violated(
                        Law::RetiredKeyringStaysRetired,
                        format!("[{}] keyring {ring}, retired by [{at}], reads live again", sample.label),
                    );
                }
                (Some(_), None) => {
                    self.rings.insert(ring.clone(), RingObservation::Live);
                }
                (None, Some(RingObservation::Live)) => {
                    self.rings.insert(ring.clone(), RingObservation::Retired(sample.label.clone()));
                }
                (Some(_), Some(RingObservation::Live)) | (None, None | Some(RingObservation::Retired(_))) => {}
            }
        }
        Ok(())
    }
}

/// `RTDB.System.Sim.settlementWatch`: every observation of a settled claim's line (a purge receipt, a hold, a served
/// claim, a lease end) goes through the one retraction rule `logkeeper_primitives::observe_verdict` (Lean
/// `Settlement.Verdict.observe`) as a reader of the line: it must rise in the information order
/// `pending < decided < revoked` (`Observed::line_accepts`, `Verdict.line_accepts_iff`), so no observation retracts a
/// decision (`Settlement.Writer.lines_mono`); a decided claim raised to `revoked` (`Observed::Revoked`) owes exactly one
/// incident (`Settlement.Writer.incident_once`), and an incident no such revocation owes is a violation. Logkeeper O15
/// reads quorum evidence through the same rule as a reader of evidence (`Observed::evidence_accepts`). The watch is
/// keyed by claim identity, so a restarted writer's replay is judged from the verdict already observed, never from
/// `pending` (`Logkeeper.Fold.machineM_checkpoint`).
pub struct SettlementWatch<D> {
    verdicts: BTreeMap<String, Settled<D>>,
    owed: BTreeSet<String>,
    raised: BTreeSet<String>,
}

impl<D> Default for SettlementWatch<D> {
    fn default() -> Self {
        Self { verdicts: BTreeMap::new(), owed: BTreeSet::new(), raised: BTreeSet::new() }
    }
}

impl<D: Clone + PartialEq + fmt::Debug> SettlementWatch<D> {
    /// Judges `claim` read as `verdict` against every earlier observation of it.
    pub fn observe(&mut self, claim: &str, verdict: Settled<D>) -> Verdict {
        let before = self.verdicts.get(claim).cloned().unwrap_or(Settled::Pending);
        let (held, step) = observe_verdict(before.clone(), verdict.clone());
        if !step.line_accepts() {
            return violated(
                Law::Settlement,
                format!("claim {claim} read {verdict:?} after {before:?} ({step:?}): a settled verdict retracted"),
            );
        }
        if step == Observed::Revoked {
            self.owed.insert(claim.to_owned());
        }
        self.verdicts.insert(claim.to_owned(), held);
        Ok(())
    }

    /// Judges an incident the system raised for `claim`.
    pub fn incident(&mut self, claim: &str) -> Verdict {
        if self.raised.contains(claim) {
            return violated(Law::Settlement, format!("claim {claim} raised a second incident for one revocation"));
        }
        if !self.owed.remove(claim) {
            return violated(Law::Settlement, format!("claim {claim} raised an incident no revocation of a decision owes"));
        }
        self.raised.insert(claim.to_owned());
        Ok(())
    }

    /// At the end of a run: every revocation of a decided claim raised its incident.
    pub fn settled(&self) -> Verdict {
        match self.owed.first() {
            None => Ok(()),
            Some(claim) => violated(Law::Settlement, format!("claim {claim} was revoked after it was decided and raised no incident")),
        }
    }
}

/// The tail a process served of one database before its end: the database, the highest position served (the kept
/// claim, which implies every lower one), and the frontier of the database's declared loss, if one was declared.
pub struct ServedTailObservation {
    pub db: u128,
    pub served_through: u64,
    pub frontier: Option<u64>,
}

/// One incident a process raised, as its incident feed (`rtdb_served::served::Revocations::raised`, the Fold of its served
/// log, Lean `RTDB.Log.Served`) names it: the database, the position of the claim it revokes (`RevocationIncident::claim`) and the loss's frontier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RaisedIncident {
    pub db: u128,
    pub claim: u64,
    pub frontier: u64,
}

/// One incident per revocation (history 4, Phase 19 F15 item 2): `RTDB.System.Sim.settlementWatch` over the tails a
/// process was seen to serve and the incidents it raised, the Fold of its served log (Lean `RTDB.Log.Served`). Each served tail is a decided line, named
/// by its database and the loss that judges it; a declared loss reads it again, revoked exactly when the claim is above
/// the frontier (`logkeeper_law::claim_survives_loss`, Lean `Settlement.Frontier.survives_iff`); and every raised
/// incident must be owed by one such revocation, once (`Settlement.Frontier.served_settles`, `Served.served_run_once`).
/// Zero incidents for a revoked tail and two for one are both violations, and so is an incident for a tail the loss kept.
/// A second incident for the same loss at another claim (a tail served again after its revocation, 09 G9) is a second
/// incident for one revocation, not a new one: the line is the loss's, not the claim position's.
///
/// The incident is keyed by its own claim (09 G20): a writer may serve past what the harness saw it serve, so the
/// incident's claim must be revoked by the loss (`claim > frontier`) and at least the highest position seen served
/// (`served_through`), not equal to it. `complete` judges the end of a run (every owed incident raised); a run judged
/// midway is judged only for retractions, unowed and second incidents.
pub fn revocations(served: &[ServedTailObservation], raised: &[RaisedIncident], complete: bool) -> Verdict {
    let line_of = |db: u128, frontier: Option<u64>| format!("{db:032x}@loss{frontier:?}");
    let mut watch = SettlementWatch::default();
    for tail in served {
        let line = line_of(tail.db, tail.frontier);
        watch.observe(&line, Settled::Decided(tail.served_through))?;
        if let Some(frontier) = tail.frontier {
            let read = if claim_survives_loss(frontier, tail.served_through) {
                Settled::Decided(tail.served_through)
            } else {
                Settled::Revoked
            };
            watch.observe(&line, read)?;
        }
    }
    for incident in raised {
        if claim_survives_loss(incident.frontier, incident.claim) {
            return violated(Law::Settlement, format!("{incident:?} revokes a claim its loss kept"));
        }
        let below = served.iter().find(|tail| {
            tail.db == incident.db && tail.frontier == Some(incident.frontier) && incident.claim < tail.served_through
        });
        if let Some(tail) = below {
            return violated(
                Law::Settlement,
                format!("{incident:?} names a claim below the position {} the process was seen to serve", tail.served_through),
            );
        }
        watch.incident(&line_of(incident.db, Some(incident.frontier)))?;
    }
    if complete { watch.settled() } else { Ok(()) }
}

/// `RTDB.System.Sim.splitReads`: every read of one section at one cut answers the same through every split it was read
/// through: hot, after graduation to cold Parquet, after offload into a cold manifest, after restart
/// (`RTDB.System.Sim.split_invariant` from `Logkeeper.Fold.Fold.readCut_split`; `Fold.offload_preserves`). A section
/// names what the reads fold over, including the erasures already applied, so an erase starts a new section.
pub struct SplitReads<A> {
    answers: BTreeMap<(String, i64), (String, A)>,
}

impl<A> Default for SplitReads<A> {
    fn default() -> Self {
        Self { answers: BTreeMap::new() }
    }
}

impl<A: PartialEq + fmt::Debug> SplitReads<A> {
    /// Judges the read of `section` at `cut` through `split` against every earlier read of that section and cut.
    pub fn observe(&mut self, section: &str, cut: i64, split: &str, answer: A) -> Verdict {
        match self.answers.get(&(section.to_owned(), cut)) {
            Some((first, expected)) if *expected != answer => violated(
                Law::SplitReads,
                format!("{section} at cut {cut} reads {answer:?} through {split}, but {expected:?} through {first}"),
            ),
            Some(_) => Ok(()),
            None => {
                self.answers.insert((section.to_owned(), cut), (split.to_owned(), answer));
                Ok(())
            }
        }
    }
}

/// One deadline judgement as `RTDB.System.Sim.TimeJudgement` sees it: the witness it read (`holder`, with its floor and
/// ceiling), the verdict taken, the true instant the witness's earliest round began and the true instant of the verdict.
/// A deadline armed from a stamp (`logkeeper_law::stamp`, `Stamp::arm`) carries its `origin`: the true instant the
/// stamp's witness span began and the length armed after the stamp.
#[derive(Clone, Debug)]
pub struct TimeJudgement {
    pub holder: String,
    pub deadline: i64,
    pub floor: Option<i64>,
    pub ceiling: Option<i64>,
    pub verdict: DeadlineVerdict,
    pub begun: i64,
    pub decided_at: i64,
    pub origin: Option<(i64, u64)>,
}

/// `RTDB.System.Sim.timeWatch`: each verdict is the shipped rule (`logkeeper_law::judge_witness`), `Past` only once true
/// time reached the deadline (`Logkeeper.WitnessedTime.passed_true_at_decision`), `NotYet` only for a deadline after the
/// witness's span began (`BeforeSound`), a deadline armed `n` after a stamp is `Past` only once true time reached `n`
/// after the stamp's span began (`Stamp.cutoff_not_early`: a stamp taken below the witness ceiling arms an early
/// deadline that `judge_witness` alone judges soundly against itself, NC-STAMP), and a `Past` verdict of one holder's
/// witness never retracts (`passed_run_monotone`). The judgements of one label are judged in order.
#[derive(Default)]
pub struct TimeWatch {
    passed: BTreeSet<(String, i64)>,
}

impl TimeWatch {
    pub fn observe(&mut self, label: &str, judgement: &TimeJudgement) -> Verdict {
        let TimeJudgement { holder, deadline, floor, ceiling, verdict, begun, decided_at, origin } = judgement;
        let rule = judge_witness(*floor, *ceiling, *deadline);
        if rule != *verdict {
            return violated(
                Law::WitnessedTime,
                format!("[{label}] {holder} judged {deadline} {verdict:?} where the rule judges {floor:?}/{ceiling:?} {rule:?}"),
            );
        }
        match verdict {
            DeadlineVerdict::Past if deadline > decided_at => {
                return violated(
                    Law::WitnessedTime,
                    format!("[{label}] {holder} judged {deadline} past at true instant {decided_at}"),
                );
            }
            DeadlineVerdict::NotYet if begun >= deadline => {
                return violated(
                    Law::WitnessedTime,
                    format!("[{label}] {holder} judged {deadline} not yet of a span that began at {begun}"),
                );
            }
            _ => {}
        }
        if *verdict == DeadlineVerdict::Past
            && let Some((stamped, n)) = origin
            && i128::from(*stamped) + i128::from(*n) > i128::from(*decided_at)
        {
            return violated(
                Law::WitnessedTime,
                format!(
                    "[{label}] {holder} judged {deadline}, armed {n} after a stamp of a span begun at {stamped}, past at true instant {decided_at}"
                ),
            );
        }
        let key = (holder.clone(), *deadline);
        if *verdict == DeadlineVerdict::Past {
            self.passed.insert(key);
        } else if self.passed.contains(&key) {
            return violated(Law::WitnessedTime, format!("[{label}] {holder} judged {deadline} {verdict:?} after it passed"));
        }
        Ok(())
    }
}

/// Fixed deadlines armed from one stamp: the first witness stamps (01's `logkeeper_law::stamp`, Lean
/// `Logkeeper.WitnessedTime.Stamp.assign`, through the production `rtdb_domain::lapse::stamp`) and each deadline is armed
/// after it (`Stamp::arm`, `Stamp.cutoff_not_early`), carrying the stamp's span start as its origin. Each deadline is
/// judged at every later witness twice: by the production judgement of the fresh witness, and by the rule over the
/// witness accumulated across every sample (`meet_floor`, `meet_ceiling`), whose `Past` verdicts must never retract.
#[derive(Default)]
pub struct DeadlineProbe {
    deadlines: Vec<(i64, (i64, u64))>,
    held: Option<(Option<i64>, Option<i64>, i64)>,
    watch: TimeWatch,
}

/// The probe's arming delays, in microseconds after the stamp.
pub const PROBE_DELAYS_US: [u64; 4] = [0, 50_000, 500_000, 5_000_000];

/// The deadlines `delays` after the stamp `stamp_at` assigns under the witness `[floor, ceiling]` whose span began at
/// `begun`, each with its origin; none when the stamp is refused or a deadline would pass `i64` (refused, never
/// saturated). `stamp_at` is the stamping rule under judgement: production passes `logkeeper_law::stamp`.
pub fn armed_from_stamp(
    floor: i64, ceiling: i64, begun: i64, delays: &[u64], stamp_at: impl Fn(Option<i64>, i64) -> Option<Stamp>,
) -> Vec<(i64, (i64, u64))> {
    let Some(origin) = stamp_at(Some(ceiling), floor) else { return Vec::new() };
    delays.iter().filter_map(|delay| origin.arm(*delay).map(|deadline| (deadline, (begun, *delay)))).collect()
}

impl DeadlineProbe {
    /// Judges one fresh witness `[floor, ceiling]` taken over the true span `[begun, decided_at]`; `judged` is the
    /// production judgement of a deadline against that witness.
    pub fn observe(
        &mut self, label: &str, floor: i64, ceiling: i64, begun: i64, decided_at: i64, judged: impl Fn(i64) -> DeadlineVerdict,
    ) -> Verdict {
        if self.deadlines.is_empty() {
            self.deadlines = armed_from_stamp(floor, ceiling, begun, &PROBE_DELAYS_US, stamp);
        }
        self.judge(label, floor, ceiling, begun, decided_at, judged)
    }

    /// Judges the probe's deadlines at one fresh witness, as [`DeadlineProbe::observe`] does once they are armed.
    pub fn judge(
        &mut self, label: &str, floor: i64, ceiling: i64, begun: i64, decided_at: i64, judged: impl Fn(i64) -> DeadlineVerdict,
    ) -> Verdict {
        let held = match self.held {
            None => (Some(floor), Some(ceiling), begun),
            Some((held_floor, held_ceiling, held_begun)) => {
                (meet_floor(held_floor, Some(floor)), meet_ceiling(held_ceiling, Some(ceiling)), held_begun.min(begun))
            }
        };
        self.held = Some(held);
        for (deadline, origin) in self.deadlines.clone() {
            let fresh = TimeJudgement {
                holder: "fresh".to_owned(),
                deadline,
                floor: Some(floor),
                ceiling: Some(ceiling),
                verdict: judged(deadline),
                begun,
                decided_at,
                origin: Some(origin),
            };
            self.watch.observe(label, &fresh)?;
            let accumulated = TimeJudgement {
                holder: "held".to_owned(),
                deadline,
                floor: held.0,
                ceiling: held.1,
                verdict: judge_witness(held.0, held.1, deadline),
                begun: held.2,
                decided_at,
                origin: Some(origin),
            };
            self.watch.observe(label, &accumulated)?;
        }
        Ok(())
    }

    /// Arms the probe's deadlines by a stamping rule other than production's: a planted stamp fault (NC-STAMP).
    pub fn arm_with(&mut self, deadlines: Vec<(i64, (i64, u64))>) {
        self.deadlines = deadlines;
    }
}

/// Who judged a lease (`RTDB.System.Sim.LeaseSide`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseSide {
    /// The holder asks whether it may use the lease.
    Holder,
    /// The granter asks whether the lease has ended.
    Granter,
}

/// One lease judgement as `RTDB.System.Sim.LeaseJudgement` sees it: the lease and its fence, the witness read, whether
/// the judging process rebooted since that witness, the verdict (holder: usable; granter: ended), the host clock reading
/// (recorded, never read by the rule), the true instant the witness's span began and the true instant of the verdict.
#[derive(Clone, Debug)]
pub struct LeaseJudgement {
    pub lease: String,
    pub fence: i64,
    pub side: LeaseSide,
    pub floor: Option<i64>,
    pub ceiling: Option<i64>,
    pub rebooted: bool,
    pub verdict: bool,
    pub host: i64,
    pub begun: i64,
    pub decided_at: i64,
    /// A host-monotonic holder's reading: the send's instant, the monotonic count since it (µs) and the rate bound
    /// (ppm). X-5 makes the count inflated by the rate its ceiling (`Lease.monotonic_ceiling`).
    pub reading: Option<(i64, u64, u32)>,
}

impl LeaseJudgement {
    /// `LeaseJudgement.rule`: the holder's half is `Lease.usable` (`witness_before` at the ceiling, which a reboot
    /// forgets: `Witness.forget`), the end's half is the fence passed at the floor (`witness_passed`, `Lease.expire`).
    /// A host-monotonic holder's ceiling is `send + inflate(count, rate)` (`Lease.inflate`, `rate_max_elapsed_us`).
    pub fn rule(&self) -> bool {
        let read = match self.reading {
            Some((send, count, rate_ppm)) => {
                rate_max_elapsed_us(count, rate_ppm).and_then(|max| i64::try_from(max).ok()).and_then(|max| send.checked_add(max))
            }
            None => self.ceiling,
        };
        let ceiling = if self.rebooted { None } else { read };
        match self.side {
            LeaseSide::Holder => witness_before(ceiling, self.fence),
            LeaseSide::Granter => witness_passed(self.floor, self.fence),
        }
    }
}

/// `RTDB.System.Sim.leaseWatch`: each judgement is the rule's, never the host clock's (`host_clock_inert`,
/// `rate_error_passes_nothing_early`); a use is judged on a span that began before the fence
/// (`slow_clock_does_not_extend_service`, `Lease.use_precedes_end`); an end is taken at or after the fence in true time
/// (`Lease.expire_true_at_decision`); a reboot forgets the ceiling (`reboot_invalidates_lease`); a lease keeps its first
/// fence (`Lease.renew_keeps_first`); and once ended it is never judged usable (`Lease.ended_not_usable`).
#[derive(Default)]
pub struct LeaseWatch {
    fences: BTreeMap<String, i64>,
    ended: BTreeSet<String>,
}

impl LeaseWatch {
    pub fn observe(&mut self, label: &str, judgement: &LeaseJudgement) -> Verdict {
        let LeaseJudgement { lease, fence, side, floor, ceiling, rebooted, verdict, host, begun, decided_at, reading } = judgement;
        let rule = judgement.rule();
        // A host-monotonic holder may refuse more than the rule (its timer precision only raises the ceiling).
        let departs = if reading.is_some() { *verdict && !rule } else { rule != *verdict };
        if departs {
            return violated(
                Law::Lease,
                format!(
                    "[{label}] {side:?} judged lease {lease} (fence {fence}) {verdict} where the rule judges {floor:?}/{ceiling:?} (rebooted {rebooted}, monotonic reading {reading:?}) {rule}; host clock read {host}"
                ),
            );
        }
        if *verdict && *side == LeaseSide::Holder && begun >= fence {
            return violated(Law::Lease, format!("[{label}] lease {lease} used on a span that began at {begun}, at or past its fence {fence}"));
        }
        if *verdict && *side == LeaseSide::Granter && fence > decided_at {
            return violated(Law::Lease, format!("[{label}] lease {lease} ended at true instant {decided_at}, before its fence {fence}"));
        }
        match self.fences.get(lease) {
            Some(first) if first != fence => {
                return violated(Law::Lease, format!("[{label}] lease {lease} re-armed from fence {first} to {fence}"));
            }
            Some(_) => {}
            None => {
                self.fences.insert(lease.clone(), *fence);
            }
        }
        match side {
            LeaseSide::Holder if *verdict && self.ended.contains(lease) => {
                violated(Law::Lease, format!("[{label}] lease {lease} judged usable after it ended"))
            }
            LeaseSide::Granter if *verdict => {
                self.ended.insert(lease.clone());
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

/// The production leases sampled from both sides, each a `Logkeeper.Lease` instance judged by its own production rule,
/// which the caller passes:
/// - witness leases (`LeaseProbe::observe`), granted `PROBE_LEASE_US` after the first witness's ceiling
///   (`Lease::grant`, `arm_deadline`): the generation lease (holder `rtdb_domain::lapse::before`, granter
///   `WitnessedDeadline::judge` is `Past`) and the pin lease (holder `lapse::before` at the fence, granter
///   `rtdb_history::history_pin::past_fence`, `PinFenceSettlement`);
/// - host-monotonic leases (`LeaseProbe::observe_monotonic`), armed at their send on the holder's own clock (X-5): the
///   head lease (`head_lease_rule`, the scalar of `logkeeper_law::head_lease_holds`) and the holder lease
///   (`rtdb_domain::lapse::holder_lease_holds`, `logkeeper_law::holder_lease_holds_us`).
///
/// The stage lease is not sampled: it is a history-time deadline serialized by log order, outside `Logkeeper.Lease`
/// (Phase 20 06-final, 09 G7). The host clock reading is recorded, and a reboot of the judging process forgets every
/// ceiling and restarts every monotonic count.
#[derive(Default)]
pub struct LeaseProbe {
    fences: BTreeMap<&'static str, i64>,
    rebooted: BTreeSet<&'static str>,
    sends: BTreeMap<&'static str, i64>,
    epoch: u32,
    watch: LeaseWatch,
}

/// The head lease's holder rule over the contract's parts (`logkeeper_law::head_lease_holds`: the count inflated by the
/// rate, `rate_max_elapsed_us` = `Lease.inflate`, plus the timer precision, judged `lease_holds_us` against the quiet
/// window). The contract's `KeyLeaseTime::holds` itself takes the bounds a `VerifiedAppend` signed, which no probe has;
/// this copy goes once the scalar rule is re-exported (08-to-05).
pub fn head_lease_rule(count_us: u64, quiet_us: u64, rate_ppm: u32) -> bool {
    rate_max_elapsed_us(count_us, rate_ppm)
        .and_then(|inflated| inflated.checked_add(rtdb_domain::lapse::LEASE_PRECISION_US))
        .is_some_and(|ceiling| lease_holds_us(ceiling, quiet_us))
}

/// The probe lease's length, in microseconds after the first witness's ceiling (or after the send, for the
/// host-monotonic holder).
pub const PROBE_LEASE_US: u64 = 500_000;

/// The holder lease's skew budget, which the holder keeps back from the lease it was granted.
pub const PROBE_SKEW_US: u64 = 100_000;

/// The host-monotonic probe holder's rate bound (X-5), and how slow its clock actually runs: within the bound.
pub const PROBE_RATE_PPM: u32 = 100_000;
pub const PROBE_SLOW_PPM: u64 = 50_000;

impl LeaseProbe {
    /// The judging process restarted: until its next witness, it relies on no ceiling (`reboot_invalidates_lease`);
    /// a host-monotonic holder's count restarts, so it holds nothing until it sends again (a fresh lease).
    pub fn reboot(&mut self) {
        self.rebooted = self.fences.keys().copied().collect();
        self.sends.clear();
        self.epoch += 1;
    }

    /// The count a host-monotonic holder's clock reads at true instant `now` since its send: `PROBE_SLOW_PPM` slow, a rate
    /// error within X-5's bound `PROBE_RATE_PPM`.
    pub fn slow_count(send: i64, now: i64) -> u64 {
        let elapsed = u128::try_from(now.saturating_sub(send)).unwrap_or(0);
        u64::try_from(elapsed * u128::from(1_000_000 - PROBE_SLOW_PPM) / 1_000_000).unwrap_or(u64::MAX)
    }

    /// Judges the host-monotonic holder of `lease` (`Lease.monotonic_use_precedes_end`) at true instant `now`: it sent at
    /// its first judgement since a reboot, its fence lies `fence_us` after that send, and `holds(count)` is the holder's
    /// production rule on its slow count. A use at or past the fence in true time is the slow clock extending service.
    pub fn observe_monotonic(
        &mut self, label: &str, lease: &'static str, now: i64, fence_us: u64, holds: impl Fn(u64) -> bool,
    ) -> Verdict {
        let send = *self.sends.entry(lease).or_insert(now);
        let count = Self::slow_count(send, now);
        let judgement = LeaseJudgement {
            lease: format!("{lease}-{}", self.epoch),
            fence: send.saturating_add(i64::try_from(fence_us).unwrap_or(i64::MAX)),
            side: LeaseSide::Holder,
            floor: None,
            ceiling: None,
            rebooted: false,
            verdict: holds(count),
            host: i64::try_from(count).unwrap_or(i64::MAX),
            begun: now,
            decided_at: now,
            reading: Some((send, count, PROBE_RATE_PPM)),
        };
        self.watch.observe(label, &judgement)
    }

    /// Judges the witness lease `lease` at one fresh witness `[floor, ceiling]` taken over the true span
    /// `[begun, decided_at]` at host clock reading `host`; `holds` and `ended` are its production judgements of the fence
    /// against that witness. After a reboot the rebooted holder is judged first, holding no ceiling, before the fresh
    /// witness lands.
    pub fn observe(
        &mut self, label: &str, lease: &'static str, floor: i64, ceiling: i64, host: i64, begun: i64, decided_at: i64,
        holds: impl Fn(i64) -> bool, ended: impl Fn(i64) -> bool,
    ) -> Verdict {
        let fence = match self.fences.get(lease) {
            Some(fence) => *fence,
            None => match logkeeper_law::Lease::<()>::grant(Some(ceiling), PROBE_LEASE_US) {
                Some(granted) => {
                    self.fences.insert(lease, granted.fence);
                    granted.fence
                }
                None => return Ok(()),
            },
        };
        let judgement = |side, rebooted, verdict| LeaseJudgement {
            lease: lease.to_owned(),
            fence,
            side,
            floor: Some(floor),
            ceiling: Some(ceiling),
            rebooted,
            verdict,
            host,
            begun,
            decided_at,
            reading: None,
        };
        if self.rebooted.remove(lease) {
            self.watch.observe(label, &judgement(LeaseSide::Holder, true, false))?;
        }
        self.watch.observe(label, &judgement(LeaseSide::Holder, false, holds(fence)))?;
        self.watch.observe(label, &judgement(LeaseSide::Granter, false, ended(fence)))
    }
}

/// `RTDB.System.Sim.reclaimed` (`ReclamationProgress`, the liveness half): at quiescence, past every lease and with
/// witnessed time advanced, collection passes reach one that deletes nothing and owes nothing, so every accounted object
/// no live root reaches is gone. `passes` are `(deleted, pending)` per pass, in order. That the objects a root reaches
/// are kept is `RetentionSafety`, judged by the reads that follow.
pub fn reclamation_liveness(passes: &[(usize, usize)]) -> Verdict {
    match passes.last() {
        None | Some((0, 0)) => Ok(()),
        Some((deleted, pending)) => violated(
            Law::ReclamationLiveness,
            format!("after {} collection passes the last deleted {deleted} and still owes {pending}", passes.len()),
        ),
    }
}

/// Negative controls: each oracle rejects the smallest history that breaks its law.
#[cfg(test)]
mod controls {
    use super::*;

    fn sample(label: &str, names: &[(&str, Option<&[&str]>)], sealed_by: &[(&str, &str)]) -> KeyringSample {
        KeyringSample {
            label: label.to_owned(),
            names: names
                .iter()
                .map(|(ring, names)| ((*ring).to_owned(), names.map(|names| names.iter().map(|name| (*name).to_owned()).collect())))
                .collect(),
            sealed_by: sealed_by.iter().map(|(unit, ring)| ((*unit).to_owned(), (*ring).to_owned())).collect(),
        }
    }

    fn law_of(verdict: Verdict) -> Option<Law> {
        verdict.err().map(|violation| violation.law)
    }

    #[test]
    fn stray_object_rejected() {
        let audit = CollectionAudit { strays: vec!["~objects/stray".into()], readable: true };
        assert_eq!(law_of(reclamation_progress(&audit)), Some(Law::ReclamationProgress));
        let unread = CollectionAudit { strays: vec!["~objects/stray".into()], readable: false };
        assert_eq!(law_of(reclamation_progress(&unread)), None);
    }

    #[test]
    fn successor_serving_a_write_above_the_cut_rejected() {
        let acknowledged = [
            LossWrite { key: 1, value: "kept".into(), position: 3 },
            LossWrite { key: 2, value: "lost".into(), position: 7 },
        ];
        let exact: BTreeMap<i64, String> = [(1, "kept".to_owned())].into();
        let resurrected: BTreeMap<i64, String> = [(1, "kept".to_owned()), (2, "lost".to_owned())].into();
        let truncated = BTreeMap::new();
        let observe = |rows: &BTreeMap<i64, String>, successor: u128, lost_answered_after: Option<&BTreeMap<i64, String>>| {
            declared_loss(&DeclaredLossObservation {
                lost: 1, successor, cut: 5, acknowledged: &acknowledged, successor_rows: rows, lost_answered_after,
            })
        };
        assert_eq!(law_of(observe(&exact, 2, None)), None);
        assert_eq!(law_of(observe(&resurrected, 2, None)), Some(Law::DeclaredLoss));
        assert_eq!(law_of(observe(&truncated, 2, None)), Some(Law::DeclaredLoss));
        assert_eq!(law_of(observe(&exact, 1, None)), Some(Law::DeclaredLoss));
        assert_eq!(law_of(observe(&exact, 2, Some(&resurrected))), Some(Law::DeclaredLoss));
    }

    /// The Rust images of `retracted_decision_rejected`, `silent_revocation_rejected`, `second_incident_rejected` and
    /// `incident_without_revocation_rejected`.
    #[test]
    fn settlement_retraction_and_incident_count_rejected() {
        let mut lawful = SettlementWatch::default();
        assert_eq!(law_of(lawful.observe("e", Settled::Pending)), None);
        assert_eq!(law_of(lawful.observe("e", Settled::Decided("purged"))), None);
        assert_eq!(law_of(lawful.observe("e", Settled::Revoked)), None);
        assert_eq!(law_of(lawful.incident("e")), None);
        assert_eq!(law_of(lawful.observe("e", Settled::Revoked)), None);
        assert_eq!(law_of(lawful.settled()), None);

        let mut retracted = SettlementWatch::default();
        assert_eq!(law_of(retracted.observe("e", Settled::Decided("purged"))), None);
        assert_eq!(law_of(retracted.observe("e", Settled::Pending)), Some(Law::Settlement));
        assert_eq!(law_of(retracted.observe("e", Settled::Decided("kept"))), Some(Law::Settlement));

        let mut silent = SettlementWatch::default();
        assert_eq!(law_of(silent.observe("e", Settled::Decided("purged"))), None);
        assert_eq!(law_of(silent.observe("e", Settled::Revoked)), None);
        assert_eq!(law_of(silent.settled()), Some(Law::Settlement));
        assert_eq!(law_of(silent.incident("e")), None);
        assert_eq!(law_of(silent.incident("e")), Some(Law::Settlement));

        let mut unowed = SettlementWatch::<&str>::default();
        assert_eq!(law_of(unowed.observe("e", Settled::Revoked)), None);
        assert_eq!(law_of(unowed.incident("e")), Some(Law::Settlement));
    }

    /// The Rust images of `two_deciders_rejected` (`NC-TWO-DECIDERS`, `NC-SP3-TWOLIVE`) and
    /// `duplicated_act_rewrites_rejected` (`NC-L13`): two different decisions on one line are `Observed::Contradicted`;
    /// the same decision again is lawful.
    #[test]
    fn two_decisions_on_one_line_rejected() {
        let mut watch = SettlementWatch::default();
        assert_eq!(law_of(watch.observe("count", Settled::Decided(3))), None);
        assert_eq!(law_of(watch.observe("count", Settled::Decided(3))), None);
        assert_eq!(law_of(watch.observe("count", Settled::Decided(4))), Some(Law::Settlement));
    }

    fn lease_use() -> LeaseJudgement {
        LeaseJudgement {
            lease: "l".into(), fence: 100, side: LeaseSide::Holder, floor: Some(10), ceiling: Some(50), rebooted: false,
            verdict: true, host: 40, begun: 45, decided_at: 51, reading: None,
        }
    }

    fn lease_end() -> LeaseJudgement {
        LeaseJudgement {
            side: LeaseSide::Granter, floor: Some(120), ceiling: Some(130), host: 0, begun: 125, decided_at: 131, ..lease_use()
        }
    }

    /// The Rust images of `host_clock_use_rejected` and `slow_clock_extension_rejected` (`NC-RATE`),
    /// `reboot_keeps_lease_rejected` (`NC20`), `use_after_end_rejected` (`NC-LEASE`, `NC-RELEASE`, `NC-L4`,
    /// `NC-ACTIVATE-UNADDRESSED-DIRECT`), `early_end_rejected` and `rearmed_lease_rejected` (`NC-J20-REGIONAL`,
    /// `NC-SP3-RENEWREAD`).
    #[test]
    fn a_lease_judged_off_its_witness_or_used_past_its_end_rejected() {
        let mut lawful = LeaseWatch::default();
        assert_eq!(law_of(lawful.observe("t", &lease_use())), None);
        assert_eq!(law_of(lawful.observe("t", &lease_end())), None);
        let after = LeaseJudgement { verdict: false, floor: Some(120), ceiling: Some(130), ..lease_use() };
        assert_eq!(law_of(lawful.observe("t", &after)), None);

        let on_host_clock = LeaseJudgement { ceiling: Some(120), host: 40, ..lease_use() };
        assert_eq!(law_of(LeaseWatch::default().observe("t", &on_host_clock)), Some(Law::Lease));
        let slow = LeaseJudgement { ceiling: Some(95), begun: 105, ..lease_use() };
        assert_eq!(law_of(LeaseWatch::default().observe("t", &slow)), Some(Law::Lease));
        let rebooted = LeaseJudgement { rebooted: true, ..lease_use() };
        assert_eq!(law_of(LeaseWatch::default().observe("t", &rebooted)), Some(Law::Lease));

        let mut ended = LeaseWatch::default();
        assert_eq!(law_of(ended.observe("t", &lease_end())), None);
        assert_eq!(law_of(ended.observe("t", &lease_use())), Some(Law::Lease));

        let early = LeaseJudgement { decided_at: 90, ..lease_end() };
        assert_eq!(law_of(LeaseWatch::default().observe("t", &early)), Some(Law::Lease));

        let mut rearmed = LeaseWatch::default();
        assert_eq!(law_of(rearmed.observe("t", &lease_use())), None);
        assert_eq!(law_of(rearmed.observe("t", &LeaseJudgement { fence: 190, ..lease_use() })), Some(Law::Lease));
    }

    /// The Rust image of `uninflated_reading_rejected` (`NC-RATE`, `NC-LEASE` on X-5): a host-monotonic holder that
    /// judged its raw count (99 µs) before the fence (100) where the count inflated by its rate bound (198) is past it.
    #[test]
    fn a_monotonic_holder_judged_on_its_uninflated_count_rejected() {
        let monotonic = |count, verdict| LeaseJudgement {
            floor: None, ceiling: None, verdict, reading: Some((0, count, 500_000)), ..lease_use()
        };
        assert_eq!(law_of(LeaseWatch::default().observe("t", &monotonic(40, true))), None);
        assert_eq!(law_of(LeaseWatch::default().observe("t", &monotonic(99, false))), None);
        assert_eq!(law_of(LeaseWatch::default().observe("t", &monotonic(99, true))), Some(Law::Lease));
    }

    #[test]
    fn the_head_lease_rule_on_a_slow_monotonic_clock_never_serves_past_its_fence() {
        let head = |count| head_lease_rule(count, PROBE_LEASE_US, PROBE_RATE_PPM);
        let mut probe = LeaseProbe::default();
        for now in (1_000..2_000_000).step_by(37_000) {
            assert_eq!(law_of(probe.observe_monotonic("m", "head", now, PROBE_LEASE_US, head)), None, "at {now}");
        }
        let raw = |count: u64| count < PROBE_LEASE_US;
        let mut uninflated = LeaseProbe::default();
        let late = (0..2_000_000).step_by(1_000).map(|now| law_of(uninflated.observe_monotonic("m", "head", now, PROBE_LEASE_US, raw)));
        assert!(late.into_iter().any(|law| law == Some(Law::Lease)), "a raw count serves past the fence");
    }

    #[test]
    fn a_probe_lease_over_honest_witnesses_is_lawful_and_one_held_past_a_reboot_is_not() {
        let holds = |ceiling: i64| move |fence: i64| witness_before(Some(ceiling), fence);
        let ended = |floor: i64| move |fence: i64| witness_passed(Some(floor), fence);
        let mut probe = LeaseProbe::default();
        assert_eq!(law_of(probe.observe("s", "g", 100, 110, 7, 100, 111, holds(110), ended(100))), None);
        probe.reboot();
        assert_eq!(law_of(probe.observe("t", "g", 200, 210, 7, 200, 211, holds(210), ended(200))), None);
        assert_eq!(law_of(probe.observe("u", "g", 600_200, 600_210, 7, 600_200, 600_211, holds(600_210), ended(600_200))), None);
        let mut stale = LeaseProbe::default();
        assert_eq!(law_of(stale.observe("s", "g", 100, 110, 7, 100, 111, holds(110), ended(100))), None);
        assert_eq!(law_of(stale.observe("u", "g", 600_200, 600_210, 7, 600_200, 600_211, holds(110), ended(600_200))), Some(Law::Lease));
    }

    /// One incident per revocation: none for a revoked tail, two for one, or one for a tail the loss kept are each
    /// rejected (`silent_revocation_rejected`, `second_incident_rejected`, `incident_without_revocation_rejected`).
    #[test]
    fn a_revocation_with_zero_or_two_incidents_rejected() {
        let served = [
            ServedTailObservation { db: 1, served_through: 7, frontier: Some(5) },
            ServedTailObservation { db: 2, served_through: 4, frontier: Some(5) },
            ServedTailObservation { db: 3, served_through: 9, frontier: None },
        ];
        let raised = |db, claim, frontier| RaisedIncident { db, claim, frontier };
        assert_eq!(law_of(revocations(&served, &[raised(1, 7, 5)], true)), None);
        // The writer served past what the harness saw: the incident names the higher claim, and is owed.
        assert_eq!(law_of(revocations(&served, &[raised(1, 9, 5)], true)), None);
        // 09 G9 (b): the head moved on (a `Cold` head born on the loss, a successor `Hot`) before the first checked read,
        // and nothing was raised; midway, nothing owed is judged yet.
        assert_eq!(law_of(revocations(&served, &[], true)), Some(Law::Settlement));
        assert_eq!(law_of(revocations(&served, &[], false)), None);
        // 09 G9 (a): a replica fenced, settled, published its tail again and settled again: a second incident for the
        // same loss, at the same or a lower claim.
        assert_eq!(law_of(revocations(&served, &[raised(1, 7, 5), raised(1, 7, 5)], false)), Some(Law::Settlement));
        assert_eq!(law_of(revocations(&served, &[raised(1, 7, 5), raised(1, 6, 5)], false)), Some(Law::Settlement));
        assert_eq!(law_of(revocations(&served, &[raised(1, 7, 5), raised(2, 4, 5)], true)), Some(Law::Settlement));
        assert_eq!(law_of(revocations(&served, &[raised(1, 7, 5), raised(3, 9, 9)], true)), Some(Law::Settlement));
        // An incident below what was served, or for a claim its loss kept.
        assert_eq!(law_of(revocations(&served, &[raised(1, 6, 5)], true)), Some(Law::Settlement));
        assert_eq!(law_of(revocations(&served, &[raised(1, 5, 5)], true)), Some(Law::Settlement));
    }

    /// 09 H11a: the end of a tail is decided `Lost { 7 }` while it holds claim 6 (kept, enqueued unpositioned), a claim 8
    /// is served on the same tail before the record is appended, and the record keeps the whole tail. The served history
    /// names claim 8 above the frontier, so the loss owes one incident at claim 8: none, or one at the kept claim 6, is
    /// rejected; the oracle catches it only through the highest served position, never through the record's own word.
    #[test]
    fn a_claim_served_above_the_frontier_after_the_end_was_decided_owes_its_incident() {
        let served = [ServedTailObservation { db: 4, served_through: 8, frontier: Some(7) }];
        let raised = |claim| RaisedIncident { db: 4, claim, frontier: 7 };
        assert_eq!(law_of(revocations(&served, &[raised(8)], true)), None);
        assert_eq!(law_of(revocations(&served, &[], true)), Some(Law::Settlement));
        assert_eq!(law_of(revocations(&served, &[raised(6)], true)), Some(Law::Settlement));
    }

    /// The Rust image of `split_disagreement_rejected`.
    #[test]
    fn a_read_that_changes_with_its_split_rejected() {
        let mut reads = SplitReads::default();
        assert_eq!(law_of(reads.observe("docs", 5, "hot", vec![1, 2])), None);
        assert_eq!(law_of(reads.observe("docs", 5, "cold-manifest", vec![1, 2])), None);
        assert_eq!(law_of(reads.observe("docs", 6, "cold-manifest", vec![1])), None);
        assert_eq!(law_of(reads.observe("docs", 5, "after-restart", vec![1])), Some(Law::SplitReads));
    }

    /// The Rust images of `early_lapse_rejected`, `off_rule_verdict_rejected`, `retracted_lapse_rejected` and
    /// `early_not_yet_rejected`.
    #[test]
    fn unsound_or_retracted_deadline_verdicts_rejected() {
        let lapse = TimeJudgement {
            holder: "held".into(), deadline: 10, floor: Some(12), ceiling: Some(4), verdict: DeadlineVerdict::Past,
            begun: 3, decided_at: 13, origin: None,
        };
        assert_eq!(law_of(TimeWatch::default().observe("t", &lapse)), None);
        let early = TimeJudgement { decided_at: 9, ..lapse.clone() };
        assert_eq!(law_of(TimeWatch::default().observe("t", &early)), Some(Law::WitnessedTime));
        let off_rule = TimeJudgement { verdict: DeadlineVerdict::NotYet, ..lapse.clone() };
        assert_eq!(law_of(TimeWatch::default().observe("t", &off_rule)), Some(Law::WitnessedTime));
        let mut watch = TimeWatch::default();
        assert_eq!(law_of(watch.observe("t", &lapse)), None);
        let forgotten = TimeJudgement { floor: None, ceiling: None, verdict: DeadlineVerdict::Undetermined, ..lapse.clone() };
        assert_eq!(law_of(watch.observe("u", &forgotten)), Some(Law::WitnessedTime));
        let not_yet = TimeJudgement {
            holder: "fresh".into(), deadline: 10, floor: None, ceiling: Some(4), verdict: DeadlineVerdict::NotYet,
            begun: 10, decided_at: 11, origin: None,
        };
        assert_eq!(law_of(TimeWatch::default().observe("t", &not_yet)), Some(Law::WitnessedTime));
    }

    /// The Rust image of `early_cutoff_rejected` (`NC-STAMP`): a stamp taken at the witness floor (2) instead of its
    /// ceiling arms the deadline `2 + 8 = 10`, which `judge_witness` judges `Past` soundly at the floor 12 at true
    /// instant 13; but the stamp's span began at 6, so the cutoff armed 8 after it is not passed before 14
    /// (`Stamp.cutoff_not_early`). The deadline armed from production's stamp, the ceiling, is lawful.
    #[test]
    fn a_deadline_armed_from_a_stamp_below_its_ceiling_rejected() {
        let early = TimeJudgement {
            holder: "fresh".into(), deadline: 10, floor: Some(12), ceiling: Some(15), verdict: DeadlineVerdict::Past,
            begun: 11, decided_at: 13, origin: Some((6, 8)),
        };
        assert_eq!(law_of(TimeWatch::default().observe("t", &early)), Some(Law::WitnessedTime));
        let stamped = armed_from_stamp(2, 7, 6, &[8], stamp);
        assert_eq!(stamped, vec![(15, (6, 8))]);
        let at_floor = armed_from_stamp(2, 7, 6, &[8], |_, floor| Stamp::new(floor, floor));
        assert_eq!(at_floor, vec![(10, (6, 8))]);
    }

    #[test]
    fn a_probe_over_honest_witnesses_is_lawful_and_one_that_lapses_early_is_not() {
        let mut probe = DeadlineProbe::default();
        let rule = |floor: i64, ceiling: i64| move |deadline: i64| judge_witness(Some(floor), Some(ceiling), deadline);
        assert_eq!(law_of(probe.observe("s", 100, 110, 100, 111, rule(100, 110))), None);
        assert_eq!(law_of(probe.observe("t", 600_000, 600_010, 600_000, 600_011, rule(600_000, 600_010))), None);
        let mut lying = DeadlineProbe::default();
        assert_eq!(law_of(lying.observe("s", 100, 110, 100, 111, |_| DeadlineVerdict::Past)), Some(Law::WitnessedTime));
    }

    /// The Rust images of `garbage_kept_rejected` and `unsettled_collection_rejected`.
    #[test]
    fn collection_that_never_settles_rejected() {
        assert_eq!(law_of(reclamation_liveness(&[(3, 1), (1, 0), (0, 0)])), None);
        assert_eq!(law_of(reclamation_liveness(&[(3, 1), (0, 1)])), Some(Law::ReclamationLiveness));
        assert_eq!(law_of(reclamation_liveness(&[(3, 0)])), Some(Law::ReclamationLiveness));
    }

    #[test]
    fn late_puncture_rejected() {
        let late = ["rtdb_erasure_puncture_late_total"];
        let unjudged = [ErasureIncident { kind: "rtdb_erasure_puncture_unjudged_total", detail: "" }];
        let missed = [ErasureIncident { kind: "rtdb_erasure_puncture_late_total", detail: "" }];
        assert_eq!(law_of(physical_erasure_deadlines(&unjudged, &late)), None);
        assert_eq!(law_of(physical_erasure_deadlines(&missed, &late)), Some(Law::PhysicalErasure));
    }

    #[test]
    fn admission_past_the_envelope_rejected() {
        assert_eq!(law_of(bounded_resources("memory", 64, 64)), None);
        assert_eq!(law_of(bounded_resources("memory", 65, 64)), Some(Law::BoundedResources));
    }

    /// The Rust image of `before_adopter_withdraws_names_a_unit_on_a_keyring_that_did_not_seal_it`: before
    /// `5ce2b273ee`, publication named an adopted unit on the publisher's keyring, not the one that sealed it.
    #[test]
    fn naming_a_unit_another_keyring_sealed_rejected() {
        let mut watch = KeyringWatch::default();
        let before = sample("s", &[("r", Some(&[])), ("k", Some(&["u"]))], &[("u", "k")]);
        assert_eq!(law_of(watch.observe(before)), None);
        let after = sample("t", &[("r", Some(&["u"])), ("k", Some(&["u"]))], &[("u", "k")]);
        assert_eq!(law_of(watch.observe(after)), Some(Law::PublicationNamesOnlyWhatItSealed));
    }

    #[test]
    fn two_seals_require_two_readable_live_keyrings() {
        let seals = &[("a", "r"), ("b", "s")];
        assert!(!sample("miss", &[("r", Some(&[]))], seals).multiple_live_sealers());
        assert!(!sample("gone", &[("r", Some(&[])), ("s", None)], seals).multiple_live_sealers());
        assert!(sample("live", &[("r", Some(&[])), ("s", Some(&[]))], seals).multiple_live_sealers());
    }

    #[test]
    fn missing_reads_neither_retire_nor_forget_a_live_keyring() {
        let mut watch = KeyringWatch::default();
        for names in [Some(&[][..]), None] {
            watch.observe(sample("live", &[("r", Some(&[]))], &[])).unwrap();
            watch.observe(sample("unreadable", &[], &[])).unwrap();
            watch.observe(sample("read", &[("r", names)], &[])).unwrap();
        }
        assert_eq!(law_of(watch.observe(sample("revived", &[("r", Some(&[]))], &[]))), Some(Law::RetiredKeyringStaysRetired));
    }

    #[test]
    fn retired_keyring_read_live_rejected() {
        let mut watch = KeyringWatch::default();
        assert_eq!(law_of(watch.observe(sample("s", &[("r", Some(&[]))], &[]))), None);
        assert_eq!(law_of(watch.observe(sample("t", &[("r", None)], &[]))), None);
        assert_eq!(law_of(watch.observe(sample("u", &[("r", Some(&[]))], &[]))), Some(Law::RetiredKeyringStaysRetired));
    }
}
