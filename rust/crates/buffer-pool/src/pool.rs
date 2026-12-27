//! S3-FIFO with Small as the TinyLFU admission window.

use std::{
    collections::{HashMap, VecDeque},
    fmt,
    hash::{BuildHasherDefault, DefaultHasher, Hash},
    io,
    ops::Deref,
    sync::Arc,
};

use parking_lot::Mutex;
use thiserror::Error;

use crate::cms::CountMinSketch;

mod pool_step;

use pool_step::{self as step, MainTurn, SmallTurn, MAX_FREQ};

pub const PAGE_SIZE: usize = 4096;
pub type Page = [u8; PAGE_SIZE];

type Directory<K, V> = HashMap<K, V, BuildHasherDefault<DefaultHasher>>;

#[derive(Debug, Error)]
pub enum PoolError {
    #[error("the frame count must be positive and fit in the address space")]
    InvalidCapacity,
    #[error("all buffer pool frames are pinned")]
    AllFramesPinned,
    #[error("page load failed: {0}")]
    Load(#[from] io::Error),
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct PoolStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    /// Pages that left Small for Ghost without entering Main.
    pub scan_bypasses: u64,
    /// Distinct resident frames with at least one outstanding guard.
    pub pinned_frames: usize,
    /// Hits divided by all initial lookups, or zero before the first lookup.
    pub hit_ratio: f64,
}

/// An immutable view of one frame. Dropping the last guard makes it evictable.
/// Reading a pin holds no pool lock.
#[must_use = "dropping the pin releases its hold on the frame"]
pub struct PagePin(Arc<Page>);

impl Deref for PagePin {
    type Target = Page;

    fn deref(&self) -> &Page {
        &self.0
    }
}

impl fmt::Debug for PagePin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PagePin").finish_non_exhaustive()
    }
}

struct Frame {
    page: Arc<Page>,
    freq: u8,
}

impl Frame {
    fn pin_count(&self) -> usize {
        // The directory owns one reference. Only guards own others, and only
        // the pool mutex holder can issue a guard. A zero count stays zero
        // throughout victim selection and frame reuse.
        step::guards(Arc::strong_count(&self.page))
    }

    fn hit(&mut self) -> PagePin {
        self.freq = step::credited(self.freq);
        PagePin(Arc::clone(&self.page))
    }
}

/// A consumed ghost leaves a hole until the ring wraps. The reverse index
/// lets a returning key clear its old slot in constant time.
struct Ghost<K> {
    ring: Vec<Option<K>>,
    slots: Directory<K, usize>,
    next: usize,
}

impl<K: Clone + Eq + Hash> Ghost<K> {
    fn remove(&mut self, key: &K) {
        if let Some(index) = self.slots.remove(key)
            && let Some(slot) = self.ring.get_mut(index)
        {
            *slot = None;
        }
    }

    fn remember(&mut self, key: &K) {
        if let Some(slot) = self.ring.get_mut(self.next) {
            if let Some(expired) = slot.replace(key.clone()) {
                self.slots.remove(&expired);
            }
            self.slots.insert(key.clone(), self.next);
            self.next = step::next_slot(self.next, self.ring.len());
        }
    }
}

struct State<K> {
    capacity: usize,
    main_limit: usize,
    frames: Directory<K, Frame>,
    small: VecDeque<K>,
    main: VecDeque<K>,
    ghost: Ghost<K>,
    sketch: CountMinSketch,
    hits: u64,
    misses: u64,
    evictions: u64,
    scan_bypasses: u64,
}

/// A fixed number of 4 KiB frames, allocated on first use and then recycled.
/// Keys must identify immutable page contents across concurrent loads.
pub struct S3FifoBufferPool<K> {
    state: Mutex<State<K>>,
}

impl<K: Clone + Eq + Hash> S3FifoBufferPool<K> {
    pub fn new(capacity: usize) -> Result<Self, PoolError> {
        if !step::admits_capacity(capacity, isize::MAX as usize / PAGE_SIZE) {
            return Err(PoolError::InvalidCapacity);
        }
        Ok(Self {
            state: Mutex::new(State {
                capacity,
                main_limit: step::main_limit(capacity),
                frames: Directory::default(),
                small: VecDeque::new(),
                main: VecDeque::new(),
                ghost: Ghost {
                    ring: vec![None; capacity],
                    slots: Directory::default(),
                    next: 0,
                },
                sketch: CountMinSketch::new(capacity),
                hits: 0,
                misses: 0,
                evictions: 0,
                scan_bypasses: 0,
            }),
        })
    }

    /// Pin an existing page or load its bytes outside the pool lock.
    ///
    /// Concurrent misses may both load. The first resident copy wins. A failed
    /// load never displaces a resident. Each call counts its initial lookup once,
    /// including misses that fail to load or cannot obtain a frame.
    pub fn pin(
        &self,
        key: K,
        load: impl FnOnce(&K) -> io::Result<Page>,
    ) -> Result<PagePin, PoolError> {
        {
            let mut state = self.state.lock();
            state.sketch.record(&key);
            if let Some(pin) = state.frames.get_mut(&key).map(Frame::hit) {
                state.hits = step::counted(state.hits);
                return Ok(pin);
            }
            state.misses = step::counted(state.misses);
            if state.all_pinned() {
                return Err(PoolError::AllFramesPinned);
            }
        }

        let bytes = load(&key)?;
        let mut state = self.state.lock();
        if let Some(frame) = state.frames.get_mut(&key) {
            return Ok(frame.hit());
        }
        state.install(key, bytes)
    }

    /// Observe residency without affecting frequency, queue order or stats.
    pub fn contains(&self, key: &K) -> bool {
        self.state.lock().frames.contains_key(key)
    }

    pub fn stats(&self) -> PoolStats {
        let state = self.state.lock();
        let requests = state.hits as f64 + state.misses as f64;
        PoolStats {
            hits: state.hits,
            misses: state.misses,
            evictions: state.evictions,
            scan_bypasses: state.scan_bypasses,
            pinned_frames: state.frames.values().filter(|f| f.pin_count() > 0).count(),
            hit_ratio: if step::was_asked(state.hits, state.misses) {
                state.hits as f64 / requests
            } else {
                0.0
            },
        }
    }
}

impl<K: Clone + Eq + Hash> State<K> {
    fn all_pinned(&self) -> bool {
        !step::has_fresh_frame(self.frames.len(), self.capacity)
            && self.frames.values().all(|f| f.pin_count() > 0)
    }

    fn install(&mut self, key: K, bytes: Page) -> Result<PagePin, PoolError> {
        let returning = self.ghost.slots.contains_key(&key);
        let page = if step::has_fresh_frame(self.frames.len(), self.capacity) {
            Arc::new(bytes)
        } else {
            self.recycle(&key, returning, bytes)?
        };

        if returning {
            self.ghost.remove(&key);
        }
        if step::enters_main(returning, self.main.len(), self.main_limit) {
            self.main.push_back(key.clone());
        } else {
            self.small.push_back(key.clone());
        }
        let pin = PagePin(Arc::clone(&page));
        self.frames.insert(key, Frame { page, freq: 0 });
        Ok(pin)
    }

    /// Takes the frame of another page for `bytes`.
    fn recycle(
        &mut self,
        incoming: &K,
        returning: bool,
        bytes: Page,
    ) -> Result<Arc<Page>, PoolError> {
        let victim = self
            .victim(incoming, returning)
            .ok_or(PoolError::AllFramesPinned)?;
        let mut frame = self
            .frames
            .remove(&victim)
            .ok_or(PoolError::AllFramesPinned)?;
        *Arc::make_mut(&mut frame.page) = bytes;
        self.evictions = step::counted(self.evictions);
        Ok(frame.page)
    }

    fn victim(&mut self, incoming: &K, returning: bool) -> Option<K> {
        // A ghost hit can skip probation, but must beat a full Main first.
        if step::challenges_main(returning, self.main.len(), self.main_limit)
            && let Some(victim) = self.challenge(incoming)
        {
            return Some(victim);
        }

        // Small borrows unused Main space during warm-up. Inspect each entry
        // at most once, even if every Small frame is pinned.
        for _ in 0..self.small.len() {
            let candidate = self.small.pop_front()?;
            if let Some(victim) = self.judge_small(candidate)? {
                return Some(victim);
            }
        }
        // All remaining Small frames are pinned. Use an unpinned Main frame
        // even if that temporarily shrinks Main below its target.
        self.main_victim()
    }

    /// Moves the oldest page of Small where its turn says. The inner `None`
    /// says that it stays resident and that no other page left in its place.
    fn judge_small(&mut self, candidate: K) -> Option<Option<K>> {
        let frame = self.frames.get(&candidate)?;
        match step::small_turn(
            frame.pin_count(),
            frame.freq,
            self.main.len(),
            self.main_limit,
        ) {
            SmallTurn::Keep => {
                self.small.push_back(candidate);
                return Some(None);
            }
            SmallTurn::Promote => {
                self.main.push_back(candidate);
                return Some(None);
            }
            SmallTurn::Challenge => {
                if let Some(victim) = self.challenge(&candidate) {
                    self.main.push_back(candidate);
                    return Some(Some(victim));
                }
            }
            SmallTurn::Evict => {}
        }

        // A one-touch page never makes Main spend a second chance.
        self.scan_bypasses = step::counted(self.scan_bypasses);
        self.ghost.remember(&candidate);
        Some(Some(candidate))
    }

    fn challenge(&mut self, candidate: &K) -> Option<K> {
        let victim = self.main_victim()?;
        if step::outranks(self.sketch.estimate(candidate), self.sketch.estimate(&victim)) {
            Some(victim)
        } else {
            self.main.push_front(victim);
            None
        }
    }

    fn main_victim(&mut self) -> Option<K> {
        // Three credits plus a final visit suffice for every unpinned frame.
        for _ in 0..=MAX_FREQ {
            let mut spent_credit = false;
            for _ in 0..self.main.len() {
                let key = self.main.pop_front()?;
                let frame = self.frames.get_mut(&key)?;
                match step::main_turn(frame.pin_count(), frame.freq) {
                    MainTurn::Keep => {}
                    MainTurn::Evict => return Some(key),
                    MainTurn::Spend(left) => {
                        frame.freq = left;
                        spent_credit = true;
                    }
                }
                self.main.push_back(key);
            }
            if !spent_credit {
                break;
            }
        }
        None
    }
}
