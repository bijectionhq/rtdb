//! Minimize the first failing seed of a sweep unless RTDB_DST_NO_SHRINK=1.
//! Replay the same test with RTDB_DST_SEED and the printed comma-separated retained step IDs.
//! Each trial owns its mask and runs a fresh deterministic scenario on the original worker.
//! RTDB_DST_SHRINK_MAX_TRIALS defaults to 48 replays including validation, or 0 for unlimited.

use std::{
    cell::{Cell, RefCell},
    collections::HashSet,
    env,
    panic::{self, AssertUnwindSafe},
    sync::{Arc, Once, atomic::{AtomicBool, Ordering}},
};

use rtdb_guidance::replay;

#[derive(Clone, Default)]
pub enum Mask {
    #[default]
    All,
    Only(Arc<[u64]>),
}

impl Mask {
    pub fn keeps(&self, id: u64) -> bool {
        match self {
            Self::All => true,
            Self::Only(ids) => ids.binary_search(&id).is_ok(),
        }
    }

    /// Reserve stable IDs before executing any conditional or concurrent work.
    pub fn steps<const N: usize>(&self, start: u64) -> [bool; N] {
        std::array::from_fn(|i| self.keeps(start + i as u64))
    }

    fn parse(value: &str, count: u64) -> Self {
        let ids: Vec<u64> = if value == "none" {
            Vec::new()
        } else {
            value.split(',').map(|id| id.parse().expect("invalid RTDB_DST_MASK step")).collect()
        };
        assert!(ids.iter().all(|&id| id < count), "RTDB_DST_MASK step outside plan");
        assert!(ids.windows(2).all(|pair| pair[0] < pair[1]), "RTDB_DST_MASK must be increasing");
        Self::Only(ids.into())
    }
}

fn encode(ids: &[u64]) -> String {
    if ids.is_empty() {
        return "none".into();
    }
    ids.iter().map(u64::to_string).collect::<Vec<_>>().join(",")
}

pub fn seeds(configured: impl FnOnce() -> Vec<u64>) -> Vec<u64> {
    if let Ok(seed) = env::var("RTDB_DST_SEED") {
        return vec![seed.parse().expect("invalid RTDB_DST_SEED")];
    }
    assert!(env::var_os("RTDB_DST_MASK").is_none(), "RTDB_DST_MASK requires RTDB_DST_SEED");
    configured()
}

// Only a standalone sweep or the fleet merger can judge coverage across seeds.
pub fn require_coverage(count: usize, allow_short: bool) -> bool {
    match count {
        1 => false,
        2..=7 if allow_short => false,
        8.. => true,
        _ => panic!("Sometimes gates require at least 8 seeds, one debug seed, or RTDB_DST_ALLOW_SHORT_RUN=1 for 2–7 seeds"),
    }
}

#[test]
fn short_run_bypass_is_bounded() {
    assert!(!require_coverage(1, false));
    assert!(!require_coverage(7, true));
    assert!(require_coverage(8, true));
    assert!(panic::catch_unwind(|| require_coverage(2, false)).is_err());
    assert!(panic::catch_unwind(|| require_coverage(0, true)).is_err());
}

#[derive(Clone, Copy, PartialEq)]
enum Capture {
    Initial,
    Trial,
}

#[derive(Clone, PartialEq, Eq)]
struct Failure {
    site: String,
    payload: Option<String>,
    observations: Vec<(&'static str, u64, Vec<u8>)>,
}

thread_local! {
    static OBSERVED: RefCell<Vec<(&'static str, u64, Vec<u8>)>> = const { RefCell::new(Vec::new()) };
    static CAPTURE: Cell<Option<Capture>> = const { Cell::new(None) };
    static PANICS: RefCell<Vec<Failure>> = const { RefCell::new(Vec::new()) };
}

// Keep one ordered segment between consecutive panics. Later attempts by
// the same client cannot overwrite an earlier acquisition or its outcome.
pub fn observe_bytes(phase: &'static str, actor: u64, value: &[u8]) {
    if CAPTURE.get().is_some() {
        OBSERVED.with_borrow_mut(|seen| seen.push((phase, actor, value.to_vec())));
    }
}

pub fn observe(phase: &'static str, actor: u64, value: impl std::fmt::Debug) {
    if CAPTURE.get().is_some() {
        let detail = format!("{value:?}").into_bytes();
        OBSERVED.with_borrow_mut(|seen| seen.push((phase, actor, detail)));
    }
}

// Preserve libtest's diagnostics on every thread except the worker replaying candidates.
fn install_hook() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let previous = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            // A caught panic can precede an unrelated terminal panic. Keep
            // their order, even if an unstable wrapper prevents reduction.
            let capture = CAPTURE.get();
            if capture.is_some() {
                PANICS.with_borrow_mut(|panics| panics.push(Failure {
                    site: info.location().map_or_else(String::new, ToString::to_string),
                    payload: info.payload_as_str().map(str::to_owned),
                    observations: OBSERVED.take(),
                }));
            }
            if capture != Some(Capture::Trial) {
                previous(info);
            }
        }));
    });
}

fn failure(payload: &(dyn std::any::Any + Send)) -> Option<Vec<Failure>> {
    let escaped = payload.downcast_ref::<String>().map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())?;
    let panics = PANICS.take();
    (OBSERVED.with_borrow(Vec::is_empty)
        && panics.last()?.payload.as_deref() == Some(escaped)
        && panics.iter().all(|panic| panic.payload.is_some())).then_some(panics)
}

const DEFAULT_MAX_TRIALS: usize = 48;

fn max_trials() -> usize {
    let Some(value) = env::var_os("RTDB_DST_SHRINK_MAX_TRIALS") else {
        return DEFAULT_MAX_TRIALS;
    };
    value.to_str().and_then(|s| s.parse().ok()).unwrap_or_else(|| {
        eprintln!("Invalid RTDB_DST_SHRINK_MAX_TRIALS={value:?}, using {DEFAULT_MAX_TRIALS}");
        DEFAULT_MAX_TRIALS
    })
}

fn minimize<T>(
    count: u64,
    original: Vec<Failure>,
    max_trials: usize,
    scenario: impl Fn(Mask) -> T,
) -> Option<Vec<u64>> {
    let trial = |ids: &[u64]| {
        PANICS.with_borrow_mut(Vec::clear);
        OBSERVED.with_borrow_mut(Vec::clear);
        CAPTURE.set(Some(Capture::Trial));
        let result = panic::catch_unwind(AssertUnwindSafe(|| scenario(Mask::Only(ids.into()))));
        CAPTURE.set(None);
        result.err().and_then(|payload| failure(payload.as_ref()))
    };
    let all: Vec<_> = (0..count).collect();
    if trial(&all).as_ref() != Some(&original) {
        return None;
    }
    // Reserve the first and last replay for validating the mask. With a tiny
    // budget the full mask is already confirmed and no candidate can be tried.
    let budget = match max_trials {
        0 => 0,
        1 | 2 => return Some(all),
        limit => limit - 2,
    };
    let reduced = reduce_masks(all, budget, |ids| trial(ids).as_ref() == Some(&original));
    // Validation deliberately bypasses the candidate cache to catch unstable failures.
    (trial(&reduced) == Some(original)).then_some(reduced)
}

fn reduce_masks(
    all: Vec<u64>,
    budget: usize,
    mut reproduces: impl FnMut(&[u64]) -> bool,
) -> Vec<u64> {
    // Accepted masks strictly shrink the plan. Only rejected masks can recur.
    let mut rejected = HashSet::<Vec<u64>>::new();
    replay::reduce_hierarchical(all, &(), budget, |ids| {
        if rejected.contains(ids) {
            return Ok(None);
        }
        if !reproduces(ids) {
            rejected.insert(ids.to_vec());
            return Ok(None);
        }
        // The reducer probes the empty mask first, so a singleton is now minimal.
        if ids.len() <= 1 {
            return Err(ids.to_vec());
        }
        Ok(Some(()))
    })
    .unwrap_or_else(|minimal| minimal)
}

#[test]
fn rejecting_a_half_also_rules_out_the_same_mask_after_a_single_deletion() {
    let mut calls = 0;
    let reduced = reduce_masks(vec![0, 1, 2, 3], 0, |ids| {
        if ids == [0, 1] {
            calls += 1;
        }
        ids.starts_with(&[0, 1, 2])
    });
    assert_eq!(calls, 1);
    assert_eq!(reduced, vec![0, 1, 2]);
}

#[test]
fn candidate_masks_are_unique_and_match_hierarchical_reduction() {
    for required in [vec![], vec![13], vec![1, 6, 14], (0..17).collect()] {
        let matches = |ids: &[u64]| required.iter().all(|id| ids.contains(id));
        let all: Vec<_> = (0..17).collect();
        let expected = replay::reduce_hierarchical(all.clone(), &(), 0, |ids| {
            Ok::<_, std::convert::Infallible>(matches(ids).then_some(()))
        }).unwrap();
        let mut seen = HashSet::new();
        let mut minimal = false;
        let reduced = reduce_masks(all, 0, |ids| {
            assert!(!minimal);
            assert!(seen.insert(ids.to_vec()));
            minimal = ids.len() <= 1 && matches(ids);
            matches(ids)
        });
        assert_eq!(reduced, expected);
        assert_eq!(reduced, required);
    }
}

pub fn run<T: PartialEq + std::fmt::Debug>(
    seed: u64,
    count: u64,
    failed: &AtomicBool,
    replay_env: &str,
    scenario: impl Fn(Mask) -> T,
) -> T {
    let sampled = replay::sampled(seed);
    let scenario = |mask: Mask| {
        let first = scenario(mask.clone());
        if sampled {
            assert_eq!(first, scenario(mask), "seed {seed}: sweep replay diverged");
        }
        first
    };
    let encoded = env::var("RTDB_DST_MASK").ok();
    let mask = encoded.as_deref().map(|s| Mask::parse(s, count));
    let shrink = mask.is_none() && env::var("RTDB_DST_NO_SHRINK").as_deref() != Ok("1");
    if shrink {
        install_hook();
        PANICS.with_borrow_mut(Vec::clear);
        OBSERVED.with_borrow_mut(Vec::clear);
        CAPTURE.set(Some(Capture::Initial));
    }
    let result = panic::catch_unwind(AssertUnwindSafe(|| scenario(mask.unwrap_or_default())));
    CAPTURE.set(None);
    let payload = match result {
        Ok(result) => return result,
        Err(payload) => payload,
    };
    if !failed.swap(true, Ordering::AcqRel) {
        let replay = if sampled { "RTDB_DST_REPLAY_RATE=1 " } else { "" };
        let mut reproducer = format!("{replay}{replay_env}RTDB_DST_SEED={seed}");
        if let Some(ids) = encoded {
            reproducer.push_str(&format!(" RTDB_DST_MASK={ids}"));
        } else if shrink
            && let Some(original) = failure(payload.as_ref())
            && let Some(ids) = minimize(count, original, max_trials(), scenario)
        {
            reproducer.push_str(&format!(" RTDB_DST_MASK={}", encode(&ids)));
        }
        eprintln!("Replay: {reproducer}");
    }
    panic::resume_unwind(payload)
}

#[test]
fn retained_ids_round_trip_including_empty() {
    assert_eq!(Mask::parse("3,5", 6).steps::<4>(2), [false, true, false, true]);
    for ids in [vec![], vec![0, 3, 10]] {
        let mask = Mask::parse(&encode(&ids), 11);
        assert_eq!((0..11).filter(|&id| mask.keeps(id)).collect::<Vec<_>>(), ids);
    }
}

#[cfg(test)]
fn original_failure(scenario: &impl Fn(Mask)) -> Vec<Failure> {
    install_hook();
    PANICS.with_borrow_mut(Vec::clear);
    OBSERVED.with_borrow_mut(Vec::clear);
    CAPTURE.set(Some(Capture::Trial));
    let result = panic::catch_unwind(AssertUnwindSafe(|| scenario(Mask::All)));
    CAPTURE.set(None);
    failure(result.unwrap_err().as_ref()).unwrap()
}

#[test]
fn shrink_requires_the_same_panic_and_rechecks_the_reproducer() {
    let scenario = |mask: Mask| {
        if mask.keeps(1) && mask.keeps(6) {
            panic!("original");
        }
        panic!("different");
    };
    let original = original_failure(&scenario);
    assert_eq!(minimize(8, original.clone(), 0, scenario), Some(vec![1, 6]));
    assert_eq!(minimize(8, original, 0, |_| ()), None);
}

#[test]
fn shrink_budget_includes_validation_and_rechecks_the_last_accepted_mask() {
    let trials = Cell::new(0);
    let scenario = |mask: Mask| {
        trials.set(trials.get() + 1);
        if mask.keeps(0) {
            panic!("original");
        }
    };
    let original = original_failure(&scenario);
    for (limit, expected, calls) in [(1, 128, 1), (2, 128, 1), (3, 128, 3), (4, 64, 4)] {
        trials.set(0);
        assert_eq!(minimize(128, original.clone(), limit, scenario), Some((0..expected).collect()));
        assert_eq!(trials.get(), calls);
    }
}

#[test]
fn same_panic_needs_both_clients_and_the_original_update_target() {
    let scenario = |mask: Mask| {
        if mask.keeps(1) {
            observe("insert", 0, 7);
        }
        if mask.keeps(2) {
            observe("update", 1, if mask.keeps(3) { 7 } else { 8 });
        }
        panic!("same assertion");
    };
    let original = original_failure(&scenario);
    assert_eq!(minimize(5, original, 0, scenario), Some(vec![1, 2, 3]));
}

#[test]
fn caught_panic_cannot_replace_the_terminal_observation() {
    let scenario = |mask: Mask| {
        let _ = panic::catch_unwind(|| panic!("caught"));
        if mask.keeps(1) {
            panic!("lost receipt");
        }
        panic!("setup refused");
    };
    let original = original_failure(&scenario);
    assert_eq!(minimize(3, original, 0, scenario), Some(vec![1]));
}

#[test]
fn the_same_last_attempt_cannot_hide_a_lost_or_reordered_acquisition() {
    let scenario = |mask: Mask| {
        if mask.keeps(0) {
            observe_bytes("acquire", 1, &[7]);
        }
        if mask.keeps(1) {
            observe_bytes("acquire", 2, &[7]);
        }
        if mask.keeps(2) {
            observe_bytes("sync", 1, &[7]);
        }
        observe_bytes("acquire", 1, &[8]);
        observe_bytes("sync", 1, &[8]);
        panic!("same final error");
    };
    let original = original_failure(&scenario);
    assert_eq!(minimize(5, original.clone(), 0, scenario), Some(vec![0, 1, 2]));
    let mut reordered = original;
    reordered[0].observations.swap(0, 1);
    assert_eq!(minimize(5, reordered, 0, scenario), None);
}
