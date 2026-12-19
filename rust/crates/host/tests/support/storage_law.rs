//! The storage-side laws the host simulations observe, as executable oracles.
//!
//! Each function judges one law over what a simulation observed, carries the law's name, and a [`Violation`] names
//! the law and the `spec/rtdb.allium` guarantee it states. `history_law.rs` judges the client-visible history; this
//! module judges what reclamation, erasure, the resource envelopes, a declared loss and the publication keyrings did
//! to storage. `verification/rtdb/TRACE.md` § Simulation oracles maps every oracle to its law and back, and says where
//! each oracle is weaker than its law.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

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
}

impl Law {
    /// The statement the oracle checks: a Lean declaration where one states it, else the `spec/rtdb.allium` clause.
    pub fn law(self) -> &'static str {
        match self {
            Self::ReclamationProgress => "spec/rtdb.allium ReclamationProgress (liveness; no Lean eventual-deletion theorem exists)",
            Self::DeclaredLoss => "spec/rtdb.allium DeclaredLoss (s.child != s.parent; the successor's history is the lost prefix through the cut)",
            Self::PhysicalErasure => "spec/rtdb.allium PhysicalErasure (the deadline verdict, rtdb_reclaim::physical::judge_deadline)",
            Self::BoundedResources => "spec/rtdb.allium BoundedResources (for e in CapacityEnvelope: e.admitted <= e.declared)",
            Self::PublicationNamesOnlyWhatItSealed => "RTDB.Erase.KeyringProvenance.publication_names_only_what_it_sealed",
            Self::RetiredKeyringStaysRetired => "RTDB.Erase.KeyringProvenance.retired_keyring_stays_retired",
        }
    }

    /// The `spec/rtdb.allium` system guarantee the law states or refines.
    pub fn guarantee(self) -> &'static str {
        match self {
            Self::ReclamationProgress => "ReclamationProgress",
            Self::DeclaredLoss => "DeclaredLoss",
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

/// What a declared loss left: the lost database, its successor, the certified cut the declaration answered, the writes
/// the lost database acknowledged, and the rows the successor serves.
pub struct DeclaredLossObservation<'a> {
    pub lost: u128,
    pub successor: u128,
    pub cut: u64,
    pub acknowledged: &'a [LossWrite],
    pub successor_rows: &'a BTreeMap<i64, String>,
}

/// `DeclaredLoss`, the succession clauses: the successor is a new database id, its history is the lost prefix through
/// the cut (every write acknowledged at or below the cut is served with its value), and nothing acknowledged above the
/// cut and nothing no client wrote is served. The quiet-window drain clause is not observed.
pub fn declared_loss(observed: &DeclaredLossObservation<'_>) -> Verdict {
    if observed.successor == observed.lost {
        return violated(Law::DeclaredLoss, format!("the successor reuses the lost database id {:032x}", observed.lost));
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

/// The keyring observations of one run, judged step by step between consecutive samples.
#[derive(Default)]
pub struct KeyringWatch {
    previous: Option<KeyringSample>,
    /// Keyrings once read live, then read absent: retired, since the key home never deletes a created keyring.
    retired: BTreeMap<String, String>,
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
            match (names, self.retired.get(ring)) {
                (Some(_), Some(at)) => {
                    return violated(
                        Law::RetiredKeyringStaysRetired,
                        format!("[{}] keyring {ring}, retired by [{at}], reads live again", sample.label),
                    );
                }
                (None, None) => {
                    let was_live = self
                        .previous
                        .as_ref()
                        .and_then(|previous| previous.names.get(ring))
                        .is_some_and(Option::is_some);
                    if was_live {
                        self.retired.insert(ring.clone(), sample.label.clone());
                    }
                }
                _ => {}
            }
        }
        Ok(())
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
        let observe = |rows: &BTreeMap<i64, String>, successor: u128| {
            declared_loss(&DeclaredLossObservation { lost: 1, successor, cut: 5, acknowledged: &acknowledged, successor_rows: rows })
        };
        assert_eq!(law_of(observe(&exact, 2)), None);
        assert_eq!(law_of(observe(&resurrected, 2)), Some(Law::DeclaredLoss));
        assert_eq!(law_of(observe(&truncated, 2)), Some(Law::DeclaredLoss));
        assert_eq!(law_of(observe(&exact, 1)), Some(Law::DeclaredLoss));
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
    fn retired_keyring_read_live_rejected() {
        let mut watch = KeyringWatch::default();
        assert_eq!(law_of(watch.observe(sample("s", &[("r", Some(&[]))], &[]))), None);
        assert_eq!(law_of(watch.observe(sample("t", &[("r", None)], &[]))), None);
        assert_eq!(law_of(watch.observe(sample("u", &[("r", Some(&[]))], &[]))), Some(Law::RetiredKeyringStaysRetired));
    }
}
