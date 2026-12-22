//! The per-stream release of a long-lived answer on a multiplexed HTTP/2 connection.
//!
//! A long-lived answer stream (a change feed) cannot admit its releases to its stream's [`super::StreamEgress`]: that
//! cutoff only moves earlier, so a feed's first page would end the feed at its window although later pages carry fresh
//! ones.
//! Each batch of its frames is instead released by the [`AnswerRelease`] minted for it, and no frame of the batch enters
//! its HTTP/2 stream once the release's earliest window, or one answer window from the release, has lapsed.
//! A frame enters its stream when the stream's response body pulls it, which hyper does only once h2 has accepted the
//! previous chunk; so a frame that entered before its window lapsed may still reach the socket after, bounded by h2's
//! per-stream send buffer and one encoded chunk.

use std::{collections::VecDeque, sync::Arc};

use logkeeper_contract::effects::{Monotonic, WallClock};
use rtdb_trust::release::AnswerRelease;
use rtdb_value::error::{Anomaly, Result};

use crate::delivery::{DeliveryCutoff, DeliveryGrant, cleared::Cleared};

/// One batch of a long-lived answer stream's frames, released together by the authority minted for them.
pub struct ReleasedFrames<T> {
    frames: VecDeque<T>,
    cutoff: DeliveryCutoff,
    /// The custody the frames' closure check left, held and checked until the last frame has entered the stream.
    custody: Vec<DeliveryGrant>,
}

impl<T> ReleasedFrames<T> {
    /// [`Self::release`] for frames whose erasure closure was rechecked after their read, or that no erase can reach.
    pub fn cleared(
        frames: Cleared<Vec<T>>, release: AnswerRelease, monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>,
    ) -> Result<Self> {
        let (frames, custody) = frames.into_parts();
        custody.iter().try_for_each(DeliveryGrant::check)?;
        custody.iter().for_each(DeliveryGrant::observe_answer);
        Ok(Self { custody, ..Self::release(frames, release, monotonic, wall)? })
    }

    /// Consumes `release` for `frames`: they may enter their stream until the release's earliest window, and at most
    /// one answer window from now, lapses.
    pub fn release(
        frames: Vec<T>, release: AnswerRelease, monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>,
    ) -> Result<Self> {
        let window = DeliveryCutoff::answer_window(Arc::clone(&monotonic), Arc::clone(&wall));
        let cutoff = release.into_bounds().into_iter().try_fold(window, |earliest, bound| {
            if !bound.applies_to(&monotonic) {
                return Err(unbounded());
            }
            let cutoff = DeliveryCutoff::from_sample(bound.sampled, bound.clock, bound.allowance, Arc::clone(&monotonic), &wall)
                .ok_or_else(unbounded)?;
            Ok::<_, Anomaly>(earliest.earlier(&cutoff))
        })?;
        Ok(Self::under(frames, cutoff))
    }

    fn under(frames: Vec<T>, cutoff: DeliveryCutoff) -> Self {
        Self { frames: frames.into(), cutoff, custody: Vec::new() }
    }

    /// The cutoff every frame of this batch is fenced by, which a routed origin caps its keeper witness by
    /// ([`DeliveryCutoff::relay_witness`]).
    pub fn cutoff(&self) -> &DeliveryCutoff {
        &self.cutoff
    }

    /// The next frame to enter the stream; once the release's window has lapsed, a refusal in place of every frame
    /// left.
    pub fn next_frame(&mut self) -> Option<Result<T>> {
        let frame = self.frames.pop_front()?;
        if !self.cutoff.is_live() {
            self.frames.clear();
            return Some(Err(lapsed()));
        }
        if let Err(error) = self.custody.iter().try_for_each(DeliveryGrant::check) {
            self.frames.clear();
            return Some(Err(error));
        }
        Some(Ok(frame))
    }
}

fn unbounded() -> Anomaly {
    Anomaly::from_code(crate::errors::ANSWER_EGRESS, "The answer release window cannot bound this stream")
}

fn lapsed() -> Anomaly {
    Anomaly::from_code(crate::errors::ANSWER_EGRESS, "The answer release window lapsed before the frame entered its stream")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn a_configured_release_still_ends_within_one_answer_window() {
        let monotonic = rtdb_effects::system::monotonic();
        let wall = rtdb_effects::system::wall();
        let mut frames = ReleasedFrames::release(
            vec![1, 2], AnswerRelease::for_configured_read(), Arc::clone(&monotonic), Arc::clone(&wall),
        ).unwrap();
        let window = DeliveryCutoff::answer_window(monotonic, wall);
        assert!(window.covers(&frames.cutoff));
        assert_eq!(frames.next_frame().unwrap().unwrap(), 1);
        assert_eq!(frames.next_frame().unwrap().unwrap(), 2);
        assert!(frames.next_frame().is_none());
    }

    #[test]
    fn no_frame_enters_its_stream_after_the_release_window_lapses() {
        let monotonic = rtdb_effects::system::monotonic();
        let wall = rtdb_effects::system::wall();
        let lapsed = DeliveryCutoff::from_clock_sample(
            monotonic.now(), wall.now(), Duration::ZERO, Arc::clone(&monotonic), Arc::clone(&wall),
        ).unwrap();
        let mut frames = ReleasedFrames::under(vec![1, 2], lapsed);
        assert!(frames.next_frame().unwrap().is_err());
        assert!(frames.next_frame().is_none(), "a lapsed release withholds every frame left in its batch");
    }
}
