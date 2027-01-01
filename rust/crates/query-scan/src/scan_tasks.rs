#[path = "scan_tasks_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scan_tasks_step;

use crate::invalid;
use std::{collections::VecDeque, sync::Arc};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::iid_bounds::child_ends;
use rtdb_storage_encoding::id::Iid;
use rtdb_value::error::Result;

use crate::page_range::{PageRange, pages_of_part};

pub const SCAN_LOOK_AHEAD_TASKS: usize = 63;
const READY_TASK_BYTES: usize = SCAN_LOOK_AHEAD_TASKS * std::mem::size_of::<ScanTask>() + 256;

impl PageRange {
    /// The part of a range of `depth` base-four digits that goes on with `bucket`.
    fn child(self,depth: u8,bucket: u8) -> Self {
        let (lower, upper) = child_ends((self.lower.0, self.upper.0), usize::from(depth), bucket);
        Self { lower: Iid(lower), upper: Iid(upper) }
    }

    /// The common prefix must end on a whole base-four digit. A page already forms a task
    /// only when it covers every suffix of that prefix, including the two endpoints.
    fn is_prefix(self) -> bool {
        let lower = u128::from_be_bytes(self.lower.0);
        let upper = u128::from_be_bytes(self.upper.0);
        let bits = (lower ^ upper).leading_zeros() & !1;
        let suffix = u128::MAX.checked_shr(bits).unwrap_or(0);
        lower & suffix == 0 && upper == (lower | suffix)
    }
}

pub struct ScanTask { pub range: PageRange, pub pages: Vec<usize>, _reservation: Arc<MemoryReservation> }
struct Work { task: ScanTask, depth: u8 }
struct ReadyTasks { tasks: VecDeque<ScanTask>, _reservation: Arc<MemoryReservation> }
enum Remaining {
    Ordered { ranges: Vec<PageRange>, next: usize },
    Split(Subdivision),
}
struct Subdivision { ranges: Vec<PageRange>, stack: Vec<Work>, memory: Arc<MemoryBudget> }

/// Tasks leave the plan in ascending order of their IID ranges.
pub struct ScanTaskPlan { remaining: Remaining, ready: Option<ReadyTasks>, memory: Arc<MemoryBudget>, _reservation: Arc<MemoryReservation> }
impl ScanTaskPlan {
    pub fn new(ranges: impl ExactSizeIterator<Item=PageRange>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bound = ranges.len().checked_mul(std::mem::size_of::<PageRange>()).and_then(|bytes|bytes.checked_add(scan_tasks_step::plan_overhead(std::mem::size_of::<Work>()))).ok_or_else(size)?;
        let reservation = memory.reserve(bound)?;
        let ranges: Vec<_> = ranges.collect();
        if ranges.iter().any(|range|range.lower > range.upper) { return Err(invalid(crate::errors::SCAN_PAGE_RANGE,"Source page has inverted IID bounds")); }
        let ordered = ranges.iter().zip(ranges.iter().skip(1)).all(|(left, right)| left.upper < right.lower);
        let remaining = if ordered && ranges.iter().all(|range| range.is_prefix()) {
            Remaining::Ordered { ranges, next: 0 }
        } else {
            let mut stack = Vec::with_capacity(scan_tasks_step::stack_capacity());
            let indices = memory.reserve(index_bytes(ranges.len())?)?;
            let task = ScanTask {
                range: PageRange { lower: Iid([0;16]), upper: Iid([255;16]) },
                pages: (0..ranges.len()).collect(), _reservation: indices,
            };
            stack.push(Work { task, depth: 0 });
            Remaining::Split(Subdivision { ranges, stack, memory: Arc::clone(memory) })
        };
        Ok(Self { remaining, ready: None, memory: Arc::clone(memory), _reservation: reservation })
    }
    pub fn next(&mut self) -> Result<Option<ScanTask>> {
        if let Some(mut ready) = self.ready.take()
            && let Some(task) = ready.tasks.pop_front()
        {
            if scan_tasks_step::keep_ready(ready.tasks.len()) { self.ready = Some(ready); }
            return Ok(Some(task));
        }
        self.advance()
    }

    pub fn look_ahead(&mut self, offset: usize) -> Option<&ScanTask> {
        if !scan_tasks_step::in_window(offset, SCAN_LOOK_AHEAD_TASKS) { return None; }
        if rtdb_buggify::buggify!("query_scan.scan_tasks.disable_lookahead", 120_000) {
            return None;
        }
        let queued = self.ready.as_ref().map_or(0, |ready| ready.tasks.len());
        if scan_tasks_step::extend_ready(offset, queued, SCAN_LOOK_AHEAD_TASKS) {
            self.prefetch_one()?;
        }
        self.ready.as_ref()?.tasks.get(offset)
    }

    fn prefetch_one(&mut self) -> Option<()> {
        let mut ready = match self.ready.take() {
            Some(ready) => ready,
            None => {
                let reservation = scan_tasks_step::speculative(self.memory.reserve(READY_TASK_BYTES))?;
                ReadyTasks { tasks: VecDeque::with_capacity(SCAN_LOOK_AHEAD_TASKS), _reservation: reservation }
            }
        };
        ready.tasks.extend(scan_tasks_step::speculative(self.advance()).flatten());
        if scan_tasks_step::keep_ready(ready.tasks.len()) { self.ready = Some(ready); }
        Some(())
    }

    fn advance(&mut self) -> Result<Option<ScanTask>> {
        match &mut self.remaining {
            Remaining::Split(subdivision) => subdivision.advance(),
            Remaining::Ordered { ranges, next } => {
                let Some(&range) = ranges.get(*next) else { return Ok(None); };
                // A failed lookahead must leave the page available on demand.
                let reservation = self.memory.reserve(index_bytes(1)?)?;
                let task = ScanTask { range, pages: vec![*next], _reservation: reservation };
                *next += 1;
                Ok(Some(task))
            }
        }
    }
}

impl Subdivision {
    fn advance(&mut self) -> Result<Option<ScanTask>> {
        use scan_tasks_step::PartitionStep;
        while let Some(work) = self.stack.last() {
            let covered = self.covers_task(&work.task);
            let step = scan_tasks_step::partition_step(covered, work.depth).ok_or_else(partition_error)?;
            let children = match step {
                PartitionStep::Emit => return Ok(self.stack.pop().map(|work| work.task)),
                PartitionStep::Split(depth) => self.children(work, depth)?,
            };
            self.stack.pop();
            self.stack.extend(children.into_iter().flatten());
        }
        Ok(None)
    }

    fn covers_task(&self, task: &ScanTask) -> bool {
        task.pages.iter().all(|index| {
            self.ranges.get(*index).is_some_and(|range| range.contains(task.range))
        })
    }

    fn children(&self, work: &Work, depth: u8) -> Result<[Option<Work>; 4]> {
        let mut children = [const { None }; 4];
        for (child, bucket) in children.iter_mut().zip(scan_tasks_step::stack_buckets()) {
            let range = work.task.range.child(work.depth, bucket);
            *child = self.child_work(&work.task.pages, range, depth)?;
        }
        Ok(children)
    }

    fn child_work(&self, parent: &[usize], range: PageRange, depth: u8) -> Result<Option<Work>> {
        let mut count = 0;
        for index in parent {
            let page = self.ranges.get(*index).ok_or_else(partition_error)?;
            if page.intersects(range) { count += 1; }
        }
        if !scan_tasks_step::has_pages(count) { return Ok(None); }
        let reservation = self.memory.reserve(index_bytes(count)?)?;
        let mut pages = Vec::with_capacity(count);
        pages_of_part(&self.ranges, parent, range, &mut pages);
        Ok(Some(Work { task: ScanTask { range, pages, _reservation: reservation }, depth }))
    }
}

fn partition_error() -> rtdb_value::error::Anomaly {
    invalid(crate::errors::SCAN_PAGE_RANGE, "Page bounds cannot be partitioned by IID")
}
fn index_bytes(count: usize) -> Result<usize> { rtdb_storage_encoding::byte_sum::ByteSum::of(count).times(std::mem::size_of::<usize>()).plus(256).bytes_or(size) }
fn size() -> rtdb_value::error::Anomaly { invalid(crate::errors::SCAN_TASK_SIZE,"Scan task allocation exceeds addressable memory") }

#[cfg(test)]
mod tests {
    use super::*;
    fn root() -> PageRange { PageRange { lower: Iid([0;16]),upper: Iid([255;16]) } }

    #[test]
    fn full_depth_emits_only_a_covered_task() {
        use scan_tasks_step::{partition_step, PartitionStep};
        assert!(matches!(partition_step(false, 63), Some(PartitionStep::Split(64))));
        assert!(matches!(partition_step(true, 64), Some(PartitionStep::Emit)));
        assert!(partition_step(false, 64).is_none());
        assert_eq!(scan_tasks_step::speculative(Err::<usize, _>(1)), None);
        assert_eq!(scan_tasks_step::speculative(Ok::<_, usize>(2)), Some(2));
    }

    #[test]
    fn ancestor_pages_repeat_across_all_children_in_prefix_order() {
        let memory = MemoryBudget::new(1 << 20);
        let child = root().child(0,1);
        let grandchild = child.child(1,2);
        let mut plan = ScanTaskPlan::new([root(),child,grandchild].into_iter(),&memory).unwrap();
        let mut tasks = Vec::new();
        while let Some(task) = plan.next().unwrap() { tasks.push((task.range,task.pages.clone())); }
        assert_eq!(tasks,vec![(root().child(0,0),vec![0]),(child.child(1,0),vec![0,1]),(child.child(1,1),vec![0,1]),(grandchild,vec![0,1,2]),(child.child(1,3),vec![0,1]),(root().child(0,2),vec![0]),(root().child(0,3),vec![0])]);
        drop(plan);assert_eq!(memory.used_bytes(),0);
    }

    #[test]
    fn task_retains_its_index_container_after_plan_drop() {
        let memory = MemoryBudget::new(1 << 20);
        let mut plan = ScanTaskPlan::new([root()].into_iter(),&memory).unwrap();
        let task = plan.next().unwrap().unwrap();
        drop(plan);assert!(memory.used_bytes() > 0);
        drop(task);assert_eq!(memory.used_bytes(),0);
    }

    #[test]
    fn only_complete_base_four_prefixes_can_be_emitted_directly() {
        let mut path = root();
        assert!(path.is_prefix());
        for depth in 0..64 {
            path = path.child(depth, depth % 4);
            assert!(path.is_prefix());
        }
        assert_eq!(path.lower, path.upper);
        let half = PageRange { lower: root().lower, upper: root().child(0, 1).upper };
        assert!(!half.is_prefix());
        let shifted = PageRange { lower: Iid(1u128.to_be_bytes()), upper: Iid(4u128.to_be_bytes()) };
        assert!(!shifted.is_prefix());
        let memory = MemoryBudget::new(1 << 20);
        let mut plan = ScanTaskPlan::new([shifted].into_iter(), &memory).unwrap();
        for id in 1u128..=4 {
            let iid = Iid(id.to_be_bytes());
            assert_eq!(plan.next().unwrap().unwrap().range, PageRange { lower: iid, upper: iid });
        }
        assert!(plan.next().unwrap().is_none());
    }

    #[test]
    fn ordered_disjoint_paths_advance_only_after_funding() {
        let ranges = [root().child(0, 0), root().child(0, 1).child(1, 2), root().child(0, 3)];
        let memory = MemoryBudget::new(1 << 20);
        let mut plan = ScanTaskPlan::new(ranges.into_iter(), &memory).unwrap();
        assert!(matches!(&plan.remaining, Remaining::Ordered { .. }));
        let reserved = memory.used_bytes();
        let pressure = memory.reserve(memory.limit_bytes() - reserved - READY_TASK_BYTES).unwrap();
        assert!(plan.look_ahead(0).is_none());
        assert_eq!(memory.used_bytes(), reserved + pressure.bytes());
        drop(pressure);
        assert_eq!(plan.look_ahead(0).unwrap().pages, [0]);
        for (page, range) in ranges.into_iter().enumerate() {
            let task = plan.next().unwrap().unwrap();
            assert_eq!(task.range, range);
            assert_eq!(task.pages, [page]);
        }
        assert!(plan.next().unwrap().is_none());
        drop(plan);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn scan_read_ahead_retries_unfunded_task_splits_in_order() {
        let memory = MemoryBudget::new(1 << 20);
        let ranges = [3, 2, 1, 0].map(|bucket| root().child(0, bucket));
        let mut plan = ScanTaskPlan::new(ranges.into_iter(), &memory).unwrap();
        let reserved = memory.used_bytes();
        let pressure = memory.reserve(memory.limit_bytes() - reserved - READY_TASK_BYTES - index_bytes(1).unwrap() * 2).unwrap();

        assert!(plan.look_ahead(0).is_none());
        assert_eq!(memory.used_bytes(), reserved + pressure.bytes());
        drop(pressure);
        assert_eq!(plan.look_ahead(0).unwrap().pages, [3]);
        assert_eq!(plan.look_ahead(1).unwrap().pages, [2]);
        for page in (0..4).rev() {
            assert_eq!(plan.next().unwrap().unwrap().pages, [page]);
        }
        assert!(plan.next().unwrap().is_none());
    }

    #[test]
    fn deepest_iid_partition_and_allocation_failure_release_plan_state() {
        let memory = MemoryBudget::new(1 << 20);
        let iid = Iid([255;16]);
        let mut plan = ScanTaskPlan::new([root(),PageRange { lower: iid,upper: iid }].into_iter(),&memory).unwrap();
        let mut count = 0;
        while let Some(task) = plan.next().unwrap() { count += 1;if task.range.lower == iid { assert_eq!(task.pages,[0,1]); } }
        assert_eq!(count,193);drop(plan);assert_eq!(memory.used_bytes(),0);
        let small = MemoryBudget::new(32);
        assert!(ScanTaskPlan::new([root()].into_iter(),&small).is_err());assert_eq!(small.used_bytes(),0);
    }
}

