//! What an erase left to the retention holds and what it took from them: the copies it made, the versions it closed without a
//! copy, the units of its hold that it met nowhere and the copies it ended.
//!
//! The numbers are fixed at the erase's own decision and stored with it. Only the erase's status answers them, for the
//! service that erases. A hold's id is never for the caller of a commit nor for an app, so no commit answer carries it.

#[path = "held_losses_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_losses_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod loss_bounds;

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{model::MAX_KEY_BYTES, submit::{HeldUnit, Hold}};

/// The most lines one erase reports.
pub const MAX_LINES: usize = 256;
/// The most bytes of hold ids one erase reports.
pub const MAX_HOLD_BYTES: usize = 64 << 10;
/// The most units that one erase reports as met nowhere.
pub const MAX_UNFOUND: usize = 256;

/// How a hold lost a version. Number 3 is reserved for a copy that a hold still owed when its version went: it is not
/// counted yet, so no record names it.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum LossKind {
    /// The erase closed the version under the hold and made no copy, since an erase of a held unit takes it.
    NotCopied = 1,
    /// The erase ended a copy that stood under the hold.
    Removed = 2,
}

impl LossKind {
    pub const ALL: [Self; 2] = [Self::NotCopied, Self::Removed];

    pub fn number(self) -> u32 { held_losses_step::loss_number(self == Self::Removed) }

    fn of(number: u32) -> Option<Self> {
        held_losses_step::removed_kind(number).map(|removed| if removed { Self::Removed } else { Self::NotCopied })
    }
}

/// A hold's id as its erase named it. Its `Debug` hides it, so that no log or trace prints it.
#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
pub struct HoldName(Vec<u8>);

impl HoldName {
    pub fn as_bytes(&self) -> &[u8] { &self.0 }
}

impl std::fmt::Debug for HoldName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("HoldName(..)") }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HeldLoss {
    pub hold: HoldName,
    pub kind: LossKind,
    /// Above zero.
    pub versions: u64,
}

/// The copies and the losses of one erase. A kind missing in `counted` was not counted, which is not the same as none.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "LossRecord", into = "LossRecord")]
pub struct HeldLosses {
    counted: BTreeSet<LossKind>,
    /// Ascending by kind and hold, each pair once.
    lines: Vec<HeldLoss>,
    omitted: u64,
    copies: u64,
    outside: u64,
    /// Strictly ascending.
    unfound: Vec<u32>,
    unfound_omitted: u64,
    /// Whether each hold is a digest of its id and not the id itself.
    digested: bool,
}

/// How many copies all operations of one erase made for the holds.
pub fn copies_of(losses: &BTreeMap<u32, HeldLosses>) -> u64 {
    losses.values().map(HeldLosses::copies).fold(0, held_losses_step::add_versions)
}

/// The stored fields of [`HeldLosses`]: a line is its hold, its kind and its versions.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossRecord {
    pub counted: Vec<u32>,
    pub lines: Vec<(Vec<u8>, u32, u64)>,
    pub omitted: u64,
    pub copies: u64,
    pub outside: u64,
    pub unfound: Vec<u32>,
    pub unfound_omitted: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub digested: bool,
}

/// What stands for the hold `id` in losses that left the region of their database: a digest over the database that issued the
/// erase and the id. Whoever holds the id can compute it again.
fn hold_digest(issuer: [u8; 16], id: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.held-loss.hold.v1\0");
    hash.update(issuer);
    hash.update(id);
    hash.finalize().into()
}

impl HeldLosses {
    pub fn counted(&self) -> &BTreeSet<LossKind> { &self.counted }
    pub fn lines(&self) -> &[HeldLoss] { &self.lines }
    /// How many lines the bound left out: the list is whole only at zero.
    pub fn omitted(&self) -> u64 { self.omitted }
    /// The copies this erase made in `sys.held`, those that records of their own wrote ahead of it included. Each counts once.
    pub fn copies(&self) -> u64 { self.copies }
    /// The versions with an image that this erase closed without a copy because they carry no unit that its hold is on. A version
    /// that the hold covers and that an erase of a held unit took is a [`LossKind::NotCopied`] and not among them.
    pub fn outside(&self) -> u64 { self.outside }
    /// The units of the hold that no version this erase closed carries, as places in the ascending order of
    /// [`crate::submit::Hold::on`]. The units themselves are not told, since this outlives the rows that carried them.
    pub fn unfound(&self) -> &[u32] { &self.unfound }
    /// How many further units were met nowhere: the list is whole only at zero.
    pub fn unfound_omitted(&self) -> u64 { self.unfound_omitted }

    /// Whether the lines name each hold by its digest.
    pub fn holds_digested(&self) -> bool { self.digested }

    /// The same losses with each hold as its digest under `issuer`, the database that erased.
    pub fn digested(self, issuer: [u8; 16]) -> Self {
        if self.digested { return self; }
        let mut lines: Vec<_> = self.lines.into_iter()
            .map(|line| HeldLoss { hold: HoldName(hold_digest(issuer, &line.hold.0).to_vec()), ..line }).collect();
        lines.sort_unstable_by(|a, b| (a.kind, &a.hold).cmp(&(b.kind, &b.hold)));
        Self { lines, digested: true, ..self }
    }

    /// Whether an erase under `hold` can have counted this. One without a hold copies nothing and misses nothing.
    pub fn fits(&self, hold: Option<&Hold>) -> bool {
        match hold {
            None => {
                let missing = self.lines.iter().filter(|line| line.kind == LossKind::NotCopied).count();
                loss_bounds::without_hold(missing, self.copies, self.outside, self.unfound.len())
            }
            Some(hold) => {
                // Both run ascending. An erase that did not find a unit which has to stand was refused.
                let mut may_be_gone = hold.on.values().zip(0_u32..).filter(|(unit, _)| **unit == HeldUnit::MayBeGone).map(|(_, place)| place);
                if !self.lines.iter().all(|line| held_losses_step::hold_matches(line.kind.number(), line.hold.0 == hold.id)) {
                    return false;
                }
                let matched = self.unfound.iter().all(|unfound| may_be_gone.any(|place| place == *unfound));
                held_losses_step::places_fit(matched, loss_bounds::room_for_omissions(self.unfound_omitted, may_be_gone.count() as u64))
            }
        }
    }
}

impl From<HeldLosses> for LossRecord {
    fn from(losses: HeldLosses) -> Self {
        Self {
            counted: losses.counted.into_iter().map(LossKind::number).collect(),
            lines: losses.lines.into_iter().map(|line| (line.hold.0, line.kind.number(), line.versions)).collect(),
            omitted: losses.omitted, copies: losses.copies,
            outside: losses.outside, unfound: losses.unfound, unfound_omitted: losses.unfound_omitted, digested: losses.digested,
        }
    }
}

fn canonical_lines(counted: &[LossKind], lines: &[HeldLoss], digested: bool) -> bool {
    if !counted.is_sorted_by(|a, b| held_losses_step::ascending(a.number(), b.number())) { return false; }
    if !lines.is_sorted_by(|a, b| held_losses_step::ordered_pair(a.kind.number(), b.kind.number(), a.hold < b.hold)) {
        return false;
    }
    if !lines.iter().all(|line| loss_bounds::valid_line(line.versions, counted.contains(&line.kind), line.hold.0.len(), MAX_KEY_BYTES, digested)) {
        return false;
    }
    let bytes = lines.iter().take(MAX_LINES).map(|line| line.hold.0.len()).sum();
    held_losses_step::report_fits(lines.len(), bytes, MAX_LINES, MAX_HOLD_BYTES)
}

impl TryFrom<LossRecord> for HeldLosses {
    type Error = &'static str;

    fn try_from(record: LossRecord) -> Result<Self, Self::Error> {
        const INVALID: &str = "An erase's held losses are not in their one form";
        let counted = record.counted.iter().map(|&number| LossKind::of(number)).collect::<Option<Vec<_>>>().ok_or(INVALID)?;
        let lines = record.lines.into_iter()
            .map(|(hold, kind, versions)| Some(HeldLoss { hold: HoldName(hold), kind: LossKind::of(kind)?, versions }))
            .collect::<Option<Vec<_>>>().ok_or(INVALID)?;
        if !canonical_lines(&counted, &lines, record.digested)
            || !record.unfound.is_sorted_by(|a, b| held_losses_step::ascending(*a, *b))
            || !loss_bounds::valid_unfound(record.unfound.len(), record.unfound_omitted, MAX_UNFOUND)
        {
            return Err(INVALID);
        }
        Ok(Self {
            counted: counted.into_iter().collect(), lines, omitted: record.omitted, copies: record.copies,
            outside: record.outside, unfound: record.unfound, unfound_omitted: record.unfound_omitted, digested: record.digested,
        })
    }
}

/// Counts the losses of one erase while it is judged.
#[derive(Default)]
pub(crate) struct LossTally {
    lost: BTreeMap<(LossKind, HoldName), u64>,
    copies: u64,
    outside: u64,
    unfound: Vec<u32>,
}

impl LossTally {
    pub(crate) fn add(&mut self, kind: LossKind, hold: &[u8]) {
        let versions = self.lost.entry((kind, HoldName(hold.to_vec()))).or_default();
        rtdb_value::counter::count(versions);
    }

    pub(crate) fn copied(&mut self, copies: u64) { self.copies = held_losses_step::add_versions(self.copies, copies); }

    pub(crate) fn outside(&mut self, versions: u64) { self.outside = held_losses_step::add_versions(self.outside, versions); }

    /// Every unit met nowhere, by its place, ascending.
    pub(crate) fn unfound(&mut self, places: Vec<u32>) { self.unfound = places; }

    /// The lines in order up to the bound, and how many it left out.
    pub(crate) fn finish(self) -> HeldLosses {
        let total = self.lost.len() as u64;
        let mut bytes = 0usize;
        let lines: Vec<_> = self.lost.into_iter().take(MAX_LINES).take_while(|((_, hold), _)| {
            bytes = bytes.saturating_add(hold.0.len());
            bytes <= MAX_HOLD_BYTES
        }).map(|((kind, hold), versions)| HeldLoss { hold, kind, versions }).collect();
        let mut unfound = self.unfound;
        let unfound_omitted = unfound.len().saturating_sub(MAX_UNFOUND) as u64;
        unfound.truncate(MAX_UNFOUND);
        HeldLosses {
            counted: LossKind::ALL.into(), omitted: total - lines.len() as u64, lines, copies: self.copies,
            outside: self.outside, unfound, unfound_omitted, digested: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cut_list_tells_how_many_lines_it_left_out() {
        let mut tally = LossTally::default();
        for hold in 0..300u32 { tally.add(LossKind::Removed, &hold.to_be_bytes()); }
        tally.add(LossKind::NotCopied, b"hold");
        tally.add(LossKind::NotCopied, b"hold");
        tally.copied(1);
        tally.copied(0);
        tally.copied(6);
        tally.outside(3);
        tally.unfound((0..300).collect());
        let losses = tally.finish();
        assert_eq!((losses.copies(), losses.outside()), (7, 3));
        assert_eq!((losses.unfound().len(), losses.unfound().last(), losses.unfound_omitted()), (MAX_UNFOUND, Some(&255), 44));
        assert_eq!((losses.lines().len(), losses.omitted()), (MAX_LINES, 45));
        assert_eq!((losses.lines()[0].kind, losses.lines()[0].versions), (LossKind::NotCopied, 2));

        let mut long = LossTally::default();
        let holds = MAX_HOLD_BYTES / MAX_KEY_BYTES + 2;
        for hold in 0..holds {
            let mut id = vec![0; MAX_KEY_BYTES];
            id[..8].copy_from_slice(&(hold as u64).to_be_bytes());
            long.add(LossKind::Removed, &id);
        }
        let long = long.finish();
        assert!(long.omitted() > 0);
        assert_eq!(long.lines().len() as u64 + long.omitted(), holds as u64);
        for whole in [losses, long, LossTally::default().finish()] {
            assert_eq!(HeldLosses::try_from(LossRecord::from(whole.clone())), Ok(whole));
        }
    }

    #[test]
    fn a_record_out_of_its_one_form_is_refused_and_no_debug_output_prints_a_hold() {
        let line = |hold: &[u8], kind, versions| (hold.to_vec(), kind, versions);
        let record = |counted: &[u32], lines: Vec<_>| HeldLosses::try_from(LossRecord {
            counted: counted.to_vec(), lines, omitted: 0, copies: 0, outside: 0, unfound: Vec::new(), unfound_omitted: 0, digested: false,
        });
        let losses = record(&[1, 2], vec![line(b"secret", 1, 4), line(b"a", 2, 1)]).unwrap();
        assert!(!format!("{losses:?}").contains("secret") && !format!("{losses:?}").contains("115"));
        for refused in [
            record(&[2, 1], Vec::new()), record(&[1, 1], Vec::new()), record(&[3], Vec::new()), record(&[1], vec![line(b"a", 2, 1)]),
            record(&[1, 2], vec![line(b"a", 1, 0)]), record(&[1, 2], vec![line(b"", 1, 1)]),
            record(&[1, 2], vec![line(b"b", 1, 1), line(b"a", 1, 1)]), record(&[1, 2], vec![line(b"a", 1, 1), line(b"a", 1, 1)]),
            record(&[1, 2], vec![line(&[1; MAX_KEY_BYTES + 1], 1, 1)]),
        ] {
            assert!(refused.is_err());
        }
        let whole = LossRecord::from(losses);
        for (unfound, unfound_omitted) in [(vec![1, 1], 0), (vec![2, 1], 0), (vec![1], 1), ((0..=MAX_UNFOUND as u32).collect(), 0)] {
            assert!(HeldLosses::try_from(LossRecord { unfound, unfound_omitted, ..whole.clone() }).is_err());
        }
    }

    /// Unrun.
    #[test]
    fn digested_losses_name_no_hold_and_keep_their_counts() {
        let mut tally = LossTally::default();
        for hold in [&b"first"[..], b"second", b"third"] { tally.add(LossKind::Removed, hold); }
        tally.add(LossKind::NotCopied, b"first");
        tally.copied(2);
        let losses = tally.finish();
        let digested = losses.clone().digested([1; 16]);
        assert!(digested.holds_digested() && !losses.holds_digested());
        assert_eq!((digested.copies(), digested.lines().len()), (2, 4));
        let named = |kind, id: &[u8]| digested.lines().iter().any(|line| line.kind == kind && line.hold.as_bytes() == hold_digest([1; 16], id));
        assert!(named(LossKind::NotCopied, b"first") && named(LossKind::Removed, b"third") && !named(LossKind::NotCopied, b"third"));
        assert_ne!(digested, losses.digested([2; 16]), "the same hold has another digest in another database");
        assert_eq!(digested.clone().digested([1; 16]), digested);
        assert_eq!(HeldLosses::try_from(LossRecord::from(digested.clone())), Ok(digested.clone()));
        let mut clear = LossRecord::from(digested);
        clear.lines = vec![(b"first".to_vec(), 2, 1)];
        assert!(HeldLosses::try_from(clear).is_err());
    }

    /// Unrun.
    #[test]
    fn a_count_names_no_unit_that_had_to_stand_and_none_beyond_its_hold() {
        let on = [(b"a".to_vec(), HeldUnit::MayBeGone), (b"b".to_vec(), HeldUnit::Stands), (b"c".to_vec(), HeldUnit::MayBeGone)];
        let hold = Hold { id: b"hold".to_vec(), at: crate::submit::HoldAt::Source, on: on.into(), rows: [].into() };
        let losses = |unfound: &[u32]| {
            let mut tally = LossTally::default();
            tally.unfound(unfound.to_vec());
            tally.finish()
        };
        for possible in [&[][..], &[0], &[2], &[0, 2]] { assert!(losses(possible).fits(Some(&hold))); }
        for impossible in [&[1][..], &[0, 1], &[3], &[0, 2, 3]] { assert!(!losses(impossible).fits(Some(&hold))); }
        assert!(!losses(&[0]).fits(None));
    }
}
