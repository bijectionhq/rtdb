//! The samples of a series stored as frames.
//!
//! A frame holds consecutive samples of one series in one row: the instant of its first sample, how the others follow
//! it, and one column of numbers per field. The caller owns the rows' meaning, as for [`crate::series_buckets`]: it
//! selects the frames visible at one knowledge cut and pushes each once, in strictly ascending start order. This module
//! owns the samples: which instants a frame holds, and where it ends.
//!
//! A frame ends where the next one starts: a sample at or after the next start is not one of the series. So the samples
//! come out strictly ascending whatever the frames overlap, and [`crate::series_buckets`] and [`crate::series_resample`]
//! take them as they take any other. Only visible frames cut: a frame that was retracted or erased cuts nothing.
//!
//! The walk answers the samples of a half-open range. A frame that starts before the range can reach into it, so the
//! caller selects from the longest frame's length before the range.

use crate::read::Admission;
use crate::workspace::{checked_add_bytes, checked_mul_bytes, entry_bytes};
use rtdb_value::algebra::cut;
use rtdb_value::error::{Anomaly, BusyKind, IncorrectKind, Kind, Result};
use std::collections::BTreeMap;
use std::mem::size_of;

/// The most samples one frame holds.
pub const MAX_FRAME_SAMPLES: usize = 8192;

fn incorrect(detail: &str) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::InvalidPredicate).code(), detail)
}

/// How a frame's samples follow its start, in microseconds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Spacing {
    /// One sample every step, above zero.
    Step(i64),
    /// Each sample's own offset: zero first, strictly ascending.
    Offsets(Vec<i64>),
}

/// One stored frame.
#[derive(Clone, Debug, PartialEq)]
pub struct Frame {
    at: i64,
    samples: usize,
    spacing: Spacing,
    columns: BTreeMap<String, Vec<f64>>,
}

impl Frame {
    /// A frame of `samples` samples from `at`. Every column holds one number per sample, and the last sample lies on the
    /// axis. A frame that does not refuses: no sample is guessed.
    pub fn new(at: i64, samples: usize, spacing: Spacing, columns: BTreeMap<String, Vec<f64>>) -> Result<Self> {
        if samples == 0 || samples > MAX_FRAME_SAMPLES {
            return Err(incorrect("A series frame holds 1 to 8192 samples"));
        }
        if columns.values().any(|column| column.len() != samples) {
            return Err(incorrect("Every column of a series frame holds one number per sample"));
        }
        let length = match &spacing {
            Spacing::Step(step) => (*step > 0).then(|| i128::from(*step) * (samples as i128 - 1)),
            Spacing::Offsets(offsets) => offsets.last().filter(|_| offsets.len() == samples && offsets.first() == Some(&0)
                && offsets.is_sorted_by(|earlier, later| earlier < later)).map(|last| i128::from(*last)),
        }.ok_or_else(|| incorrect("A series frame's samples ascend strictly from its start"))?;
        // `i64::MAX` is no instant: no half-open range of `i64` ends holds it.
        if i128::from(at) + length >= i128::from(i64::MAX) {
            return Err(incorrect("A series frame ends on the axis"));
        }
        Ok(Self { at, samples, spacing, columns })
    }

    pub fn samples(&self) -> usize { self.samples }

    /// The bytes the frame holds (checked against overflow).
    pub fn checked_held_bytes(&self) -> Result<u64> {
        let mut total = u64::try_from(size_of::<Self>())
            .map_err(|_| Anomaly::from_code(Kind::Busy(BusyKind::ResourceExhausted).code(), "Frame size overflow"))?;
        if let Spacing::Offsets(offsets) = &self.spacing {
            let count = u64::try_from(offsets.len())
                .map_err(|_| Anomaly::from_code(Kind::Busy(BusyKind::ResourceExhausted).code(), "Frame offset count overflow"))?;
            let width = u64::try_from(size_of::<i64>())
                .map_err(|_| Anomaly::from_code(Kind::Busy(BusyKind::ResourceExhausted).code(), "Frame offset width overflow"))?;
            total = checked_add_bytes(total, checked_mul_bytes(count, width)?)?;
        }
        let entry_overhead = u64::try_from(entry_bytes::<String, Vec<f64>>())
            .map_err(|_| Anomaly::from_code(Kind::Busy(BusyKind::ResourceExhausted).code(), "Frame entry overhead overflow"))?;
        let val_width = u64::try_from(size_of::<f64>())
            .map_err(|_| Anomaly::from_code(Kind::Busy(BusyKind::ResourceExhausted).code(), "Frame value width overflow"))?;
        for (name, column) in &self.columns {
            let name_len = u64::try_from(name.len())
                .map_err(|_| Anomaly::from_code(Kind::Busy(BusyKind::ResourceExhausted).code(), "Frame column name overflow"))?;
            let samples = u64::try_from(column.len())
                .map_err(|_| Anomaly::from_code(Kind::Busy(BusyKind::ResourceExhausted).code(), "Frame column length overflow"))?;
            let col_bytes = checked_add_bytes(
                checked_add_bytes(entry_overhead, name_len)?,
                checked_mul_bytes(samples, val_width)?,
            )?;
            total = checked_add_bytes(total, col_bytes)?;
        }
        Ok(total)
    }

    /// The bytes the frame holds.
    pub fn held_bytes(&self) -> u64 {
        self.checked_held_bytes().unwrap_or(u64::MAX)
    }

    /// The instant of sample `index`, which `new` admitted on the axis.
    #[allow(clippy::indexing_slicing, reason = "Callers pass an index below `samples`, and `new` admitted one offset for each sample.")]
    fn instant(&self, index: usize) -> i64 {
        match &self.spacing {
            // A frame that starts below zero can be longer than an i64 holds, though each of its instants fits.
            Spacing::Step(step) => (i128::from(self.at) + i128::from(*step) * index as i128) as i64,
            Spacing::Offsets(offsets) => self.at + offsets[index],
        }
    }

    /// The samples before `at`.
    fn before(&self, at: i64) -> usize {
        cut::partition_places(0, self.samples, |sample| self.instant(sample) < at)
    }
}

/// One sample of a visible frame.
#[derive(Clone, Copy, Debug)]
pub struct Sample<'a> {
    frame: &'a Frame,
    index: usize,
}

impl Sample<'_> {
    pub fn at(&self) -> i64 { self.frame.instant(self.index) }

    /// The number the sample holds in `field`: `None` when the frame has no such column or the number is NaN.
    pub fn number(&self, field: &str) -> Option<f64> {
        self.frame.columns.get(field).and_then(|column| column.get(self.index).copied()).filter(|number| !number.is_nan())
    }
}

/// The samples of `[from, to)` across the frames of one series. Push each visible frame once, in strictly ascending
/// start order, then [`FrameWalk::finish`]. It holds one frame, charged to the caller's [`Admission`], until the next
/// tells where it ends.
#[derive(Debug)]
pub struct FrameWalk {
    from: i64,
    to: i64,
    held: Option<Frame>,
}

impl FrameWalk {
    pub fn new(from: i64, to: i64) -> Self { Self { from, to, held: None } }

    /// Take the next frame, and hand every sample of the one before it to `emit`, ascending. A failing `emit` stops the
    /// walk and releases BOTH the emitted frame and the newly buffered frame from `memory`. A frame at or before the
    /// previous one refuses without charging `memory`.
    pub fn push<A: Admission, E: From<Anomaly>>(
        &mut self, frame: Frame, memory: &mut A, emit: impl FnMut(&Sample<'_>, &mut A) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        if self.held.as_ref().is_some_and(|held| frame.at <= held.at) {
            return Err(incorrect("A series takes each frame once, ascending").into());
        }
        let new_bytes = frame.checked_held_bytes()?;
        memory.charge(new_bytes)?;
        let end = frame.at;
        match self.held.replace(frame) {
            Some(held) => {
                if let Err(error) = self.emit(held, end, memory, emit) {
                    if let Some(dropped) = self.held.take() {
                        memory.release(dropped.held_bytes());
                    }
                    return Err(error);
                }
                Ok(())
            }
            None => Ok(()),
        }
    }

    /// Drop any currently buffered frame and release its charged bytes from `memory`.
    pub fn release<A: Admission>(mut self, memory: &mut A) {
        if let Some(held) = self.held.take() {
            memory.release(held.held_bytes());
        }
    }

    /// The samples of the last frame, which no frame cuts.
    pub fn finish<A: Admission, E: From<Anomaly>>(
        mut self, memory: &mut A, emit: impl FnMut(&Sample<'_>, &mut A) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        match self.held.take() {
            Some(held) => self.emit(held, i64::MAX, memory, emit),
            None => Ok(()),
        }
    }

    fn emit<A: Admission, E>(
        &self, frame: Frame, end: i64, memory: &mut A, mut emit: impl FnMut(&Sample<'_>, &mut A) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        let answer = (frame.before(self.from)..frame.before(self.to.min(end)))
            .try_for_each(|index| emit(&Sample { frame: &frame, index }, memory));
        memory.release(frame.held_bytes());
        answer
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{F64, Value};
    use crate::series_buckets::{BucketFold, Panes, SeriesMeasure};
    use crate::series_resample::{Basis, Instants, Method, Resampler};
    use crate::workspace::Workspace;

    fn frame(at: i64, step: i64, values: &[f64]) -> Frame {
        Frame::new(at, values.len(), Spacing::Step(step), BTreeMap::from([("g".into(), values.to_vec())])).unwrap()
    }

    fn samples(from: i64, to: i64, frames: &[Frame]) -> Vec<(i64, Option<f64>)> {
        let mut memory = Workspace::default();
        let mut walk = FrameWalk::new(from, to);
        let mut read = Vec::new();
        let mut emit = |sample: &Sample<'_>, _: &mut Workspace| { read.push((sample.at(), sample.number("g"))); Ok::<(), Anomaly>(()) };
        for frame in frames { walk.push(frame.clone(), &mut memory, &mut emit).unwrap(); }
        walk.finish(&mut memory, &mut emit).unwrap();
        assert_eq!(memory.charged(), 0);
        read
    }

    #[test]
    fn a_frame_ends_where_the_next_one_starts_and_the_range_clips_both() {
        let frames = [frame(0, 10, &[1.0, 2.0, 3.0, 4.0]), frame(20, 10, &[9.0, f64::NAN])];
        assert_eq!(samples(0, 100, &frames), vec![(0, Some(1.0)), (10, Some(2.0)), (20, Some(9.0)), (30, None)]);
        // The first frame starts before the range and reaches into it; the end is excluded.
        assert_eq!(samples(10, 30, &frames), vec![(10, Some(2.0)), (20, Some(9.0))]);
        // Without the second frame, the first one is whole.
        assert_eq!(samples(0, 100, &frames[..1]).len(), 4);
        assert!(samples(40, 100, &frames).is_empty());
        assert!(samples(10, 10, &frames).is_empty());
    }

    #[test]
    fn uneven_offsets_and_the_ends_of_the_axis_hold_their_instants() {
        let uneven = Frame::new(i64::MIN, 3, Spacing::Offsets(vec![0, 1, 7]), BTreeMap::new()).unwrap();
        assert_eq!(samples(i64::MIN, 0, &[uneven]), vec![(i64::MIN, None), (i64::MIN + 1, None), (i64::MIN + 7, None)]);
        let of = |samples, spacing| Frame::new(0, samples, spacing, BTreeMap::new());
        assert!(of(0, Spacing::Step(1)).is_err());
        assert!(of(MAX_FRAME_SAMPLES + 1, Spacing::Step(1)).is_err());
        assert!(of(2, Spacing::Step(0)).is_err());
        assert!(of(2, Spacing::Offsets(vec![0])).is_err());
        assert!(of(2, Spacing::Offsets(vec![1, 2])).is_err());
        assert!(of(2, Spacing::Offsets(vec![0, 0])).is_err());
        assert_eq!(of(3, Spacing::Step(i64::MAX / 2)).unwrap().instant(2), i64::MAX - 1);
        assert!(of(3, Spacing::Step(i64::MAX / 2 + 1)).is_err());
        let long = Frame::new(i64::MIN, 3, Spacing::Step(i64::MAX), BTreeMap::new()).unwrap();
        assert_eq!((0..3).map(|at| long.instant(at)).collect::<Vec<_>>(), [i64::MIN, -1, i64::MAX - 1]);
        assert!(Frame::new(i64::MAX - 1, 1, Spacing::Step(1), BTreeMap::new()).is_ok());
        assert!(Frame::new(i64::MAX - 1, 2, Spacing::Step(1), BTreeMap::new()).is_err());
        assert!(Frame::new(0, 2, Spacing::Step(1), BTreeMap::from([("g".into(), vec![1.0])])).is_err());
    }

    #[test]
    fn frames_fold_as_their_samples_do_and_a_field_a_frame_lacks_is_not_zero() {
        let measures = [SeriesMeasure::Count, SeriesMeasure::Present("g".into()), SeriesMeasure::Sum("g".into())];
        let other = Frame::new(40, 2, Spacing::Step(10), BTreeMap::from([("h".into(), vec![5.0, 5.0])])).unwrap();
        let frames = [frame(0, 10, &[1.0, 2.0, 3.0, 4.0]), frame(20, 10, &[9.0, f64::NAN]), other];
        let panes = || Panes::every(0, 60, 20, 0).unwrap().rolling(2).unwrap();
        let mut memory = Workspace::default();
        let mut framed = BucketFold::new(panes(), &measures);
        let mut walk = FrameWalk::new(0, 60);
        for frame in frames.iter().cloned() {
            walk.push(frame, &mut memory, |sample, memory| framed.push_sample(sample, memory)).unwrap();
        }
        walk.finish(&mut memory, |sample, memory| framed.push_sample(sample, memory)).unwrap();
        let mut flat = BucketFold::new(panes(), &measures);
        for (at, number) in samples(0, 60, &frames) {
            let value = number.map_or(Value::Null, |x| Value::Float64(F64(x)));
            flat.push(at, &BTreeMap::from([("g".to_string(), value)]), &mut memory).unwrap();
        }
        let answer = framed.finish(&mut memory).unwrap();
        assert_eq!(answer, flat.finish(&mut memory).unwrap());
        assert_eq!(answer[1].measures, vec![Value::Int64(4), Value::Int64(1), Value::Float64(F64(9.0))]);
    }

    #[test]
    fn an_instant_between_two_frames_is_resampled_from_the_samples_around_it() {
        let frames = [frame(0, 10, &[1.0, 2.0]), frame(30, 10, &[4.0])];
        let instants = Instants::listed(vec![5, 20, 35]).unwrap();
        let mut memory = Workspace::default();
        let mut resampler = Resampler::new(&instants, Method::Linear, 20).unwrap();
        let (from, to) = resampler.support();
        let mut walk = FrameWalk::new(from, to);
        let mut readings = Vec::new();
        let mut emit = |sample: &Sample<'_>, _: &mut Workspace| {
            let value = sample.number("g").map(|x| Value::Float64(F64(x)));
            resampler.push(sample.at(), value.as_ref(), |reading| { readings.push(reading); Ok::<(), Anomaly>(()) })
        };
        for frame in frames { walk.push(frame, &mut memory, &mut emit).unwrap(); }
        walk.finish(&mut memory, &mut emit).unwrap();
        resampler.finish(|reading| { readings.push(reading); Ok::<(), Anomaly>(()) }).unwrap();
        assert_eq!(readings.iter().map(|reading| (reading.value.clone(), reading.basis)).collect::<Vec<_>>(), vec![
            (Value::Float64(F64(1.5)), Basis::Linear), (Value::Float64(F64(3.0)), Basis::Linear), (Value::Null, Basis::Missing),
        ]);
    }

    #[test]
    fn a_frame_past_the_state_budget_or_out_of_order_refuses_and_holds_nothing_more() {
        let mut memory = Workspace::new(frame(0, 1, &[1.0]).held_bytes());
        let mut walk = FrameWalk::new(0, 100);
        let emit = |_: &Sample<'_>, _: &mut Workspace| Ok::<(), Anomaly>(());
        walk.push(frame(5, 1, &[1.0]), &mut memory, emit).unwrap();
        assert!(walk.push(frame(5, 1, &[1.0]), &mut memory, emit).is_err());
        let held = memory.charged();
        assert!(walk.push(frame(9, 1, &[1.0, 2.0]), &mut memory, emit).is_err());
        assert_eq!(memory.charged(), held);
        walk.finish(&mut memory, emit).unwrap();
        assert_eq!(memory.charged(), 0);
    }

    #[test]
    fn failing_emit_during_push_releases_both_prior_and_new_frame_charges() {
        let f1 = frame(0, 10, &[1.0, 2.0]);
        let f2 = frame(20, 10, &[3.0, 4.0, 5.0]);
        let mut memory = Workspace::new(f1.held_bytes() + f2.held_bytes());
        let mut walk = FrameWalk::new(0, 100);
        let ok_emit = |_: &Sample<'_>, _: &mut Workspace| Ok::<(), Anomaly>(());
        walk.push(f1.clone(), &mut memory, ok_emit).unwrap();
        assert_eq!(memory.charged(), f1.held_bytes());

        let fail_emit = |_: &Sample<'_>, _: &mut Workspace| {
            Err::<(), Anomaly>(Anomaly::from_code(Kind::Busy(BusyKind::ResourceExhausted).code(), "forced emit refusal"))
        };
        assert!(walk.push(f2.clone(), &mut memory, fail_emit).is_err());
        // Both f1 (emitted) and f2 (newly buffered) MUST be released on emit error.
        assert_eq!(memory.charged(), 0);
        assert_eq!(memory.peak(), f1.held_bytes() + f2.held_bytes());

        // Explicit release drops any buffered frame cleanly without emitting.
        let mut aborted = FrameWalk::new(0, 100);
        aborted.push(f1.clone(), &mut memory, ok_emit).unwrap();
        assert_eq!(memory.charged(), f1.held_bytes());
        aborted.release(&mut memory);
        assert_eq!(memory.charged(), 0);
    }
}
