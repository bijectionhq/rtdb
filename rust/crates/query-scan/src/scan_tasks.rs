use std::{collections::VecDeque, sync::Arc};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{id::Iid, error::Result};


pub const SCAN_LOOK_AHEAD_TASKS: usize = 63;
const READY_TASK_BYTES: usize = SCAN_LOOK_AHEAD_TASKS * std::mem::size_of::<ScanTask>() + 256;

#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub struct PageRange { pub lower: Iid, pub upper: Iid }
impl PageRange {
    pub(crate) fn confined(self, scope: Option<(Iid, Iid)>) -> Self {
        let Some((first, last)) = scope else { return self };
        let lower = self.lower.max(first);
        let upper = self.upper.min(last);
        Self { lower, upper }
    }

    fn intersects(self,other: Self) -> bool { self.lower <= other.upper && other.lower <= self.upper }
    fn contains(self,other: Self) -> bool { self.lower <= other.lower && self.upper >= other.upper }
    fn child(self,depth: u8,bucket: u8) -> Self {
        let shift = 126 - u32::from(depth) * 2;
        let lower = u128::from_be_bytes(self.lower.0) | (u128::from(bucket) << shift);
        Self { lower: Iid(lower.to_be_bytes()),upper: Iid((lower | ((1u128 << shift) - 1)).to_be_bytes()) }
    }
}

pub struct ScanTask { pub range: PageRange, pub pages: Vec<usize>, _reservation: Arc<MemoryReservation> }
struct Work { task: ScanTask, depth: u8 }
struct ReadyTasks { tasks: VecDeque<ScanTask>, _reservation: Arc<MemoryReservation> }
/// Tasks leave the plan in ascending order of their IID ranges.
pub struct ScanTaskPlan { ranges: Vec<PageRange>, stack: Vec<Work>, ready: Option<ReadyTasks>, memory: Arc<MemoryBudget>, _reservation: Arc<MemoryReservation> }
impl ScanTaskPlan {
    pub fn new(ranges: impl ExactSizeIterator<Item=PageRange>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bound = ranges.len().checked_mul(std::mem::size_of::<PageRange>()).and_then(|bytes|bytes.checked_add(193 * std::mem::size_of::<Work>() + 512)).ok_or_else(size)?;
        let reservation = memory.reserve(bound)?;
        let ranges: Vec<_> = ranges.collect();
        if ranges.iter().any(|range|range.lower > range.upper) { return Err(invalid(crate::errors::SCAN_PAGE_RANGE,"Source page has inverted IID bounds")); }
        let mut plan = Self { ranges,stack: Vec::with_capacity(193),ready: None,memory: Arc::clone(memory),_reservation: reservation };
        if !plan.ranges.is_empty() {
            let reservation = plan.memory.reserve(index_bytes(plan.ranges.len())?)?;
            plan.stack.push(Work { task: ScanTask { range: PageRange { lower: Iid([0;16]),upper: Iid([255;16]) },pages: (0..plan.ranges.len()).collect(),_reservation: reservation },depth: 0 });
        }
        Ok(plan)
    }
    pub fn next(&mut self) -> Result<Option<ScanTask>> {
        if let Some(mut ready) = self.ready.take()
            && let Some(task) = ready.tasks.pop_front()
        {
            if !ready.tasks.is_empty() { self.ready = Some(ready); }
            return Ok(Some(task));
        }
        self.advance()
    }

    pub fn look_ahead(&mut self, offset: usize) -> Option<&ScanTask> {
        if offset >= SCAN_LOOK_AHEAD_TASKS { return None; }
        if rtdb_effects::buggify!("query_scan.scan_tasks.disable_lookahead", 120_000) {
            return None;
        }
        if offset == self.ready.as_ref().map_or(0, |ready| ready.tasks.len()) {
            let mut ready = match self.ready.take() {
                Some(ready) => ready,
                None => {
                    let reservation = self.memory.reserve(READY_TASK_BYTES).ok()?;
                    ReadyTasks { tasks: VecDeque::with_capacity(SCAN_LOOK_AHEAD_TASKS), _reservation: reservation }
                }
            };
            ready.tasks.extend(self.advance().ok().flatten());
            if !ready.tasks.is_empty() { self.ready = Some(ready); }
        }
        self.ready.as_ref()?.tasks.get(offset)
    }

    #[allow(clippy::indexing_slicing, reason = "Every task takes its pages from the first one, which numbers `ranges`.")]
    fn advance(&mut self) -> Result<Option<ScanTask>> {
        while let Some(work) = self.stack.last() {
            if work.task.pages.iter().all(|index|self.ranges[*index].contains(work.task.range)) {
                return Ok(self.stack.pop().map(|work| work.task));
            }
            if work.depth == 64 { return Err(invalid(crate::errors::SCAN_PAGE_RANGE,"Page bounds cannot be partitioned by IID")); }
            // The stack hands back the bucket pushed last, which is the one to read first.
            let mut children = [const { None }; 4];
            for (child, bucket) in children.iter_mut().zip([3, 2, 1, 0]) {
                let range = work.task.range.child(work.depth,bucket);
                let count = work.task.pages.iter().filter(|index|self.ranges[**index].intersects(range)).count();
                if count == 0 { continue; }
                let reservation = self.memory.reserve(index_bytes(count)?)?;
                let mut pages = Vec::with_capacity(count);
                pages.extend(work.task.pages.iter().copied().filter(|index|self.ranges[*index].intersects(range)));
                *child = Some(Work { task: ScanTask { range,pages,_reservation: reservation },depth: work.depth + 1 });
            }
            self.stack.pop();
            self.stack.extend(children.into_iter().flatten());
        }
        Ok(None)
    }
}
fn index_bytes(count: usize) -> Result<usize> { count.checked_mul(std::mem::size_of::<usize>()).and_then(|bytes|bytes.checked_add(256)).ok_or_else(size) }
fn size() -> rtdb_value::error::Anomaly { invalid(crate::errors::SCAN_TASK_SIZE,"Scan task allocation exceeds addressable memory") }

#[cfg(test)]
mod tests {
    use super::*;
    fn root() -> PageRange { PageRange { lower: Iid([0;16]),upper: Iid([255;16]) } }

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
    fn scan_read_ahead_retries_unfunded_task_splits_in_order() {
        let memory = MemoryBudget::new(1 << 20);
        let ranges = [0, 1, 2, 3].map(|bucket| root().child(0, bucket));
        let mut plan = ScanTaskPlan::new(ranges.into_iter(), &memory).unwrap();
        let reserved = memory.used_bytes();
        let pressure = memory.reserve(memory.limit_bytes() - reserved - READY_TASK_BYTES - index_bytes(1).unwrap() * 2).unwrap();

        assert!(plan.look_ahead(0).is_none());
        assert_eq!(memory.used_bytes(), reserved + pressure.bytes());
        drop(pressure);
        assert_eq!(plan.look_ahead(0).unwrap().pages, [0]);
        assert_eq!(plan.look_ahead(1).unwrap().pages, [1]);
        for page in 0..4 {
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

fn invalid(code: rtdb_value::error::Code, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(code, message.to_string())
}
