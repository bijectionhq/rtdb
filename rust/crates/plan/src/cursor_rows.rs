use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{error::{Anomaly, Result}, value::Value};

/// A row and the lease charging it; a lease may be shared by the rows of one page, so the row records its own size.
pub struct OwnedRow { pub values: Vec<Value>, _reservation: Arc<MemoryReservation>, bytes: usize }
impl OwnedRow {
    pub fn new(values: Vec<Value>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bytes = row_bytes(&values, values.capacity())?;
        let reservation = memory.reserve(bytes)?;
        Ok(Self { values, _reservation: reservation, bytes })
    }
    pub fn with_reservation(values: Vec<Value>, reservation: Arc<MemoryReservation>) -> Result<Self> {
        let bytes = row_bytes(&values, values.capacity())?;
        if bytes > reservation.bytes() { return Err(invalid("row-reservation", "Decoded row exceeds its memory reservation")); }
        Ok(Self { values, _reservation: reservation, bytes })
    }
    pub fn bytes(&self) -> usize { self.bytes }
    pub fn copy_parts(parts: &[&[Value]], prefix_nulls: usize, suffix_nulls: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let nulls = prefix_nulls.checked_add(suffix_nulls).ok_or_else(|| invalid("row-size", "Row copy width overflow"))?;
        let width = parts.iter().try_fold(nulls, |width, part| width.checked_add(part.len()).ok_or_else(|| invalid("row-size", "Row copy width overflow")))?;
        let base = nulls.checked_mul(std::mem::size_of::<Value>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(|| invalid("row-size", "Row copy allocation overflow"))?;
        let bound = parts.iter().flat_map(|part| part.iter()).try_fold(base, |bytes, value| bytes.checked_add(value.retained_bytes()?).ok_or_else(|| invalid("row-size", "Row copy allocation overflow")))?;
        let reservation = memory.reserve(bound)?;
        let mut values = Vec::with_capacity(width);
        values.extend((0..prefix_nulls).map(|_| Value::Null));
        for part in parts { values.extend(part.iter().cloned()); }
        values.extend((0..suffix_nulls).map(|_| Value::Null));
        Self::with_reservation(values, reservation)
    }
}
pub fn row_bytes(values: &[Value], capacity: usize) -> Result<usize> {
    let spare = capacity.saturating_sub(values.len()).checked_mul(std::mem::size_of::<Value>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(|| invalid("row-size", "Retained row capacity overflow"))?;
    values.iter().try_fold(spare, |bytes, value| bytes.checked_add(value.retained_bytes()?).ok_or_else(|| invalid("row-size", "Retained row size overflow")))
}

#[async_trait]
pub trait RowCursor: Send {
    async fn next(&mut self) -> Result<Option<OwnedRow>>;
    fn trace_attributes(&self, _span: &mut dyn rtdb_observe::TraceSpan) {}
    fn scan_counts(&self) -> Option<ScanCounts> { None }
}
pub type BoxCursor = Box<dyn RowCursor>;

pub struct OwnedPage { rows: std::vec::IntoIter<OwnedRow>, _reservation: Arc<MemoryReservation> }
impl OwnedPage {
    pub fn len(&self) -> usize { self.rows.len() }
    pub fn rows(&self) -> &[OwnedRow] { self.rows.as_slice() }
    pub fn next(&mut self) -> Option<OwnedRow> { self.rows.next() }
}

pub struct PageBuilder { rows: Vec<OwnedRow>, limit: usize, reservation: Arc<MemoryReservation> }
impl PageBuilder {
    pub fn new(limit: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bytes = limit.checked_mul(std::mem::size_of::<OwnedRow>()).and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(|| invalid("page-size", "Page row container exceeds addressable memory"))?;
        let reservation = memory.reserve(bytes)?;
        Ok(Self { rows: Vec::with_capacity(limit), limit, reservation })
    }
    pub fn push(&mut self, row: OwnedRow) -> Result<()> {
        if self.rows.len() == self.limit { return Err(invalid("page-size", "Page exceeded its reserved row count")); }
        self.rows.push(row);
        Ok(())
    }
    pub fn len(&self) -> usize { self.rows.len() }
    pub fn finish(self) -> OwnedPage { OwnedPage { rows: self.rows.into_iter(), _reservation: self.reservation } }
}

#[async_trait]
pub trait PageCursor: Send {
    async fn next_page(&mut self) -> Result<Option<OwnedPage>>;
    fn trace_attributes(&self, _span: &mut dyn rtdb_observe::TraceSpan) {}
    fn scan_counts(&self) -> Option<ScanCounts> { None }
}
pub type BoxPageCursor = Box<dyn PageCursor>;

#[derive(Clone, Copy, Default)]
pub struct ScanCounts {
    pub files_pruned: u64, pub files_used: u64, pub pages_pruned: u64, pub pages_used: u64, pub rows_read: u64,
    pub join_iid_headers_checked: u64, pub join_iid_headers_rejected: u64,
}
impl ScanCounts {
    pub fn add(&mut self, other: Self) {
        self.files_pruned = self.files_pruned.saturating_add(other.files_pruned); self.files_used = self.files_used.saturating_add(other.files_used);
        self.pages_pruned = self.pages_pruned.saturating_add(other.pages_pruned); self.pages_used = self.pages_used.saturating_add(other.pages_used);
        self.rows_read = self.rows_read.saturating_add(other.rows_read);
        self.join_iid_headers_checked = self.join_iid_headers_checked.saturating_add(other.join_iid_headers_checked);
        self.join_iid_headers_rejected = self.join_iid_headers_rejected.saturating_add(other.join_iid_headers_rejected);
    }
}

fn invalid(code: &str, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum EmissionMode { ArrowFields, Execution }

impl EmissionMode {
    pub fn field_type(self, ty: &rtdb_value::logical::LogicalType) -> rtdb_value::logical::LogicalType {
        match self { Self::ArrowFields => ty.clone(), Self::Execution => rtdb_columnar::execution_type(ty) }
    }
}
