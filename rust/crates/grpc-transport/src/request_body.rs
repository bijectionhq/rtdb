//! The memory a request's bytes hold between the socket and its handler.
//!
//! tonic gathers a whole message before the service sees the call, so without this a peer that is not logged in yet could
//! fill the process with messages nobody admitted. [`MeteredBody`] charges each message as it arrives, for what arrived
//! and never for what its header declares, and gives the charge back once the decoder has taken the message: the handler
//! then charges what it decodes. A message that stops arriving is refused, and so is a call whose first message never starts:
//! it holds a place among the concurrent calls. A stream may be silent for as long as it likes after a message.

#[path = "request_body_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod request_body_step;

use std::{pin::Pin, sync::{Arc, Mutex, OnceLock, PoisonError}, task::{Context, Poll}, time::Duration};

use http_body::{Body as _, Frame, SizeHint};
use request_body_step::{Charge, Framing};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::Anomaly;
use rtdb_wire::grpc::anomaly;
use bijection_effects::{Monotonic, Pause};
use tonic::{Status, body::Body, codegen::Bytes};

/// Before admission, charge a message up to this size apart from larger ones so a few large ones cannot refuse every small one.
const SMALL: usize = 64 * 1024;
/// How long a message in progress may take for each [`SMALL`] bytes of it, or for its rest, and how long a call may take to
/// start its first message once its handler waits for it.
const STALL: Duration = Duration::from_secs(30);

/// Where the messages of one kind of caller are charged while they arrive.
#[derive(Clone)]
pub struct RequestMemory(Budgets);

#[derive(Clone)]
enum Budgets {
    Single(Arc<MemoryBudget>),
    Unadmitted(Arc<SizeClasses>),
}

struct SizeClasses {
    small: Arc<MemoryBudget>,
    large: Arc<MemoryBudget>,
}

impl RequestMemory {
    /// For callers already admitted, whose messages charge the call's own memory.
    pub fn admitted(memory: &Arc<MemoryBudget>) -> Self {
        Self(Budgets::Single(Arc::clone(memory)))
    }

    fn alone() -> Self { Self(Budgets::Single(MemoryBudget::new(ALONE_BYTES))) }

    /// For callers whose message arrives before they are admitted: together they hold a part of `memory` and leave the
    /// rest to admitted work. A message of `largest` bytes always fits that part while it is decoded, when it is charged a
    /// second time, beside another that arrives, as far as `memory` itself allows.
    pub fn unadmitted(memory: &Arc<MemoryBudget>, largest: usize) -> Self {
        let limit = memory.limit_bytes();
        Self(Budgets::Unadmitted(Arc::new(SizeClasses {
            small: memory.scope_with_limit(request_body_step::small_budget(limit, SMALL)),
            large: memory.scope_with_limit(request_body_step::large_budget(limit, largest)),
        })))
    }

    /// Where a codec charges the messages of one such call before it decodes them.
    pub fn decoding(&self) -> DecodeMemory { DecodeMemory::retaining(self.clone()) }

    /// Where a streaming decoder charges only the message currently being decoded.
    pub fn streaming(&self) -> DecodeMemory { DecodeMemory(Decoding::Message(self.clone())) }

    fn of_size(&self, bytes: usize) -> &Arc<MemoryBudget> {
        match &self.0 {
            Budgets::Single(memory) => memory,
            Budgets::Unadmitted(classes) => {
                if request_body_step::large_message(bytes, SMALL) { &classes.large } else { &classes.small }
            }
        }
    }

    /// An admitted message stays in one budget at every size.
    fn small_limit(&self) -> usize {
        let split = match &self.0 {
            Budgets::Single(_) => false,
            Budgets::Unadmitted(_) => true,
        };
        request_body_step::small_limit(split, SMALL)
    }

    /// `request` with its body charged here. `may_open_silent` is for a call that holds no place among the concurrent
    /// calls: it may wait as long as it likes before its first message.
    pub fn meter(&self, request: http::Request<Body>, may_open_silent: bool, clock: Arc<dyn Monotonic>) -> http::Request<Body> {
        let memory = self.clone();
        request.map(|inner| Body::new(MeteredBody { inner, memory, clock, framing: Framing::empty(), charge: None, stall: None, begun: may_open_silent }))
    }
}

/// Where a codec charges a message before it decodes it, for the memory that the decoded message may take.
pub struct DecodeMemory(Decoding);

enum Decoding {
    Call(Arc<CallCharge>),
    Alone(OnceLock<Arc<CallCharge>>),
    Message(RequestMemory),
}

struct CallCharge {
    memory: RequestMemory,
    held: Mutex<Option<Arc<MemoryReservation>>>,
}

impl CallCharge {
    fn new(memory: RequestMemory) -> Arc<Self> { Arc::new(Self { memory, held: Mutex::new(None) }) }

    fn shared(slot: &OnceLock<Arc<Self>>) -> &Arc<Self> {
        slot.get_or_init(|| Self::new(RequestMemory::alone()))
    }
}

impl Clone for DecodeMemory {
    fn clone(&self) -> Self {
        match &self.0 {
            Decoding::Call(call) => Self(Decoding::Call(Arc::clone(call))),
            Decoding::Alone(slot) => Self(Decoding::Call(Arc::clone(CallCharge::shared(slot)))),
            Decoding::Message(memory) => memory.streaming(),
        }
    }
}

/// What the messages of one call may take that no admission gave a budget.
const ALONE_BYTES: usize = 256 * 1024 * 1024;

impl DecodeMemory {
    /// Admission shares the same charge with the decoder and the handler.
    pub fn of(extensions: &http::Extensions) -> Self {
        extensions.get::<Self>().cloned().unwrap_or_else(Self::alone)
    }

    pub fn new(memory: &Arc<MemoryBudget>) -> Self {
        Self::retaining(RequestMemory::admitted(memory))
    }

    fn retaining(memory: RequestMemory) -> Self { Self(Decoding::Call(CallCharge::new(memory))) }

    /// A budget of its own, for a call that no admission let in: an operator's, or one that a cell ingress forwards.
    /// The codec may replace this with an admitted budget before it is ever used or shared.
    pub fn alone() -> Self { Self(Decoding::Alone(OnceLock::new())) }

    /// For a stream of messages, whose handler charges what it keeps of each as soon as it has it. A call that waits for its
    /// next message then holds nothing for the last one.
    pub fn passing(self) -> Self {
        let memory = match self.0 {
            Decoding::Call(call) => call.memory.clone(),
            Decoding::Alone(slot) => slot.into_inner().map_or_else(RequestMemory::alone, |call| call.memory.clone()),
            Decoding::Message(memory) => memory,
        };
        Self(Decoding::Message(memory))
    }

    /// Charges `bytes` for the next message, in place of the one before. The codec holds the answer while it decodes.
    pub fn charge(&self, bytes: usize) -> Result<Arc<MemoryReservation>, Anomaly> {
        let call = match &self.0 {
            Decoding::Call(call) => call,
            Decoding::Alone(slot) => CallCharge::shared(slot),
            Decoding::Message(memory) => return memory.of_size(bytes).reserve(bytes),
        };
        let mut held = call.held.lock().unwrap_or_else(PoisonError::into_inner);
        *held = None;
        let charge = call.memory.of_size(bytes).reserve(bytes)?;
        *held = Some(Arc::clone(&charge));
        Ok(charge)
    }

    /// Gives back the charge that the call holds, whose message another budget pays for from here.
    pub fn release(&self) {
        let call = match &self.0 {
            Decoding::Call(call) => call,
            Decoding::Alone(slot) => match slot.get() {
                Some(call) => call,
                None => return,
            },
            Decoding::Message(_) => return,
        };
        let previous = call.held.lock().unwrap_or_else(PoisonError::into_inner).take();
        drop(previous);
    }
}

/// Start the timeout now, even when the caller first polls it later.
pub fn pause(clock: Arc<dyn Monotonic>, duration: Duration) -> Pause<'static> {
    let deadline = clock.now().saturating_add(duration);
    Box::pin(async move { clock.sleep_until(deadline).await })
}

struct MeteredBody {
    clock: Arc<dyn Monotonic>,
    inner: Body,
    memory: RequestMemory,
    framing: Framing,
    /// What the decoder holds, and whether it is charged in the separate large-message budget.
    charge: Option<(bool, Arc<MemoryReservation>)>,
    /// When the message in progress must have grown by [`SMALL`], and its size when that was set.
    stall: Option<(Pause<'static>, usize)>,
    /// Whether the first message started to arrive, or need not.
    begun: bool,
}

impl MeteredBody {
    fn hold(&mut self, bytes: usize) -> Result<(), Status> {
        if self.charge.as_ref().is_some_and(|(_, held)| held.bytes() == bytes) { return Ok(()); }
        let exclusive = self.charge.as_mut().and_then(|(large, charge)| Arc::get_mut(charge).map(|held| (*large, held)));
        match request_body_step::charge_for(bytes, self.memory.small_limit(), exclusive) {
            Charge::Release => self.charge = None,
            Charge::Settle(held) => return held.settle_to(bytes).map_err(anomaly),
            Charge::Reserve(large) => {
                let charge = self.memory.of_size(bytes).reserve(bytes).map_err(anomaly)?;
                self.charge = Some((large, charge));
            }
        }
        Ok(())
    }

    fn stalled(&mut self, cx: &mut Context<'_>) -> bool {
        let size = self.framing.partial;
        if !request_body_step::needs_timer(size, self.begun) { return false; }
        let (deadline, _) = self.stall.get_or_insert_with(|| (pause(Arc::clone(&self.clock), STALL), size));
        deadline.as_mut().poll(cx).is_ready()
    }

    fn pending_frame(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        if self.stalled(cx) {
            Poll::Ready(Some(Err(Status::deadline_exceeded("The request message stopped arriving"))))
        } else {
            Poll::Pending
        }
    }

    fn arrived(&mut self, data: &[u8]) -> Result<(), Status> {
        let held = request_body_step::with_frame(self.framing.partial, data.len());
        self.hold(held)?;
        let completed = self.framing.advance(data);
        let first = request_body_step::first_bytes(&mut self.begun, data.len());
        let from = self.stall.as_ref().map(|(_, from)| *from);
        if request_body_step::reset_timer(first, completed, self.framing.partial, from, SMALL) {
            self.stall = None;
        }
        Ok(())
    }
}

impl http_body::Body for MeteredBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = self.get_mut();
        // The decoder asks for more only once it has taken every whole message it was given.
        let partial = this.framing.partial;
        this.hold(partial)?;
        match Pin::new(&mut this.inner).poll_frame(cx)? {
            Poll::Ready(Some(frame)) => {
                let charge = frame.data_ref().map(|data| this.arrived(data));
                Poll::Ready(Some(request_body_step::after_charge(frame, charge)))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => this.pending_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool { self.inner.is_end_stream() }

    fn size_hint(&self) -> SizeHint { self.inner.size_hint() }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;
    use request_body_step::PREFIX;

    #[test]
    fn an_unused_codec_allocates_no_private_budget_and_clones_release_the_same_charge() {
        let decoder = DecodeMemory::alone();
        decoder.release();
        let Decoding::Alone(slot) = &decoder.0 else { panic!("expected an unbound codec") };
        assert!(slot.get().is_none());
        let handler = decoder.clone();
        let charge = decoder.charge(42).unwrap();
        let budget = Arc::clone(charge.budget());
        drop(charge);
        assert_eq!(budget.used_bytes(), 42);
        handler.release();
        assert_eq!(budget.used_bytes(), 0);
        let stream = decoder.passing();
        let next = stream.charge(71).unwrap();
        assert!(Arc::ptr_eq(next.budget(), &budget));
        drop(next);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn streaming_charges_stay_separate_by_size_before_admission() {
        let node = MemoryBudget::new(1 << 24);
        let memory = RequestMemory::unadmitted(&node, 1 << 20);
        let stream = memory.streaming();
        let small = stream.charge(SMALL).unwrap();
        let large = stream.clone().charge(SMALL + 1).unwrap();
        assert!(!Arc::ptr_eq(small.budget(), large.budget()));
        assert_eq!((small.budget().used_bytes(), large.budget().used_bytes()), (SMALL, SMALL + 1));
        drop((small, large));
        assert_eq!(node.used_bytes(), 0);
    }

    #[test]
    fn a_decoded_message_is_charged_until_the_next_one_or_the_end_of_the_call() {
        let node = MemoryBudget::new(1000);
        let call = DecodeMemory::new(&node);
        drop(call.charge(600).unwrap());
        assert_eq!(node.used_bytes(), 600);
        drop(call.clone().charge(700).unwrap());
        assert_eq!(node.used_bytes(), 700, "the second message replaces the first");
        assert!(call.charge(1001).is_err());
        drop(call.charge(500).unwrap());
        call.release();
        assert_eq!(node.used_bytes(), 0);
        drop(call.charge(500).unwrap());
        drop(call);
        assert_eq!(node.used_bytes(), 0);

        let stream = DecodeMemory::new(&node).passing();
        let charge = stream.charge(600).unwrap();
        assert!(stream.charge(600).is_err());
        drop(charge);
        assert_eq!(node.used_bytes(), 0);
    }

    /// Yields its frames, then waits forever.
    struct Unfinished(VecDeque<Bytes>);

    impl http_body::Body for Unfinished {
        type Data = Bytes;
        type Error = Status;

        fn poll_frame(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
            self.0.pop_front().map_or(Poll::Pending, |bytes| Poll::Ready(Some(Ok(Frame::data(bytes)))))
        }
    }

    fn message(declared: u32, sent: usize) -> Vec<u8> {
        let mut bytes = vec![0];
        bytes.extend_from_slice(&declared.to_be_bytes());
        bytes.resize(PREFIX + sent, 7);
        bytes
    }

    fn metered(memory: &RequestMemory, frames: Vec<Vec<u8>>) -> Body {
        let body = Body::new(Unfinished(frames.into_iter().map(Bytes::from).collect()));
        memory.meter(http::Request::new(body), false, rtdb_effects::system::monotonic()).into_body()
    }

    async fn next(body: &mut Body) -> Option<Result<Frame<Bytes>, Status>> {
        std::future::poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx)).await
    }

    #[tokio::test]
    async fn an_admitted_fragment_crosses_the_size_boundary_without_paying_for_its_prefix_twice() {
        let node = MemoryBudget::new(SMALL + PREFIX);
        let mut first = message(SMALL as u32, SMALL);
        let last = first.split_off(SMALL);
        let first = Bytes::from(first);
        let inner = Body::new(Unfinished(VecDeque::from([first.clone(), Bytes::from(last)])));
        let memory = RequestMemory::admitted(&node);
        let mut body = memory.meter(http::Request::new(inner), false, rtdb_effects::system::monotonic()).into_body();
        let frame = next(&mut body).await.unwrap().unwrap();
        assert_eq!(frame.data_ref().unwrap().as_ptr(), first.as_ptr());
        assert_eq!(node.used_bytes(), SMALL);
        assert!(next(&mut body).await.unwrap().is_ok());
        assert_eq!(node.used_bytes(), SMALL + PREFIX);
        assert_eq!(node.peak_bytes(), SMALL + PREFIX);
        drop(body);
        assert_eq!(node.used_bytes(), 0);
    }

    #[test]
    fn a_completed_empty_message_counts_even_before_a_split_length() {
        let mut framing = Framing::empty();
        let mut frame = message(0, 0);
        frame.extend_from_slice(&[0, 0, 0]);
        assert!(framing.advance(&frame));
        assert_eq!((framing.partial, framing.remaining), (3, 0));
        assert!(!framing.advance(&[0, 2, 7]));
        assert_eq!((framing.partial, framing.remaining), (PREFIX + 1, 1));
        assert!(framing.advance(&[7]));
        assert_eq!((framing.partial, framing.remaining), (0, 0));
    }

    #[test]
    fn split_prefix_counts_only_the_four_network_order_length_bytes() {
        let header = [1, 2, 3, 4, 5];
        for split in 0..=PREFIX {
            let mut framing = Framing::empty();
            assert!(!framing.advance(&header[..split]));
            assert!(!framing.advance(&header[split..]));
            assert_eq!((framing.partial, framing.remaining), (PREFIX, 0x0203_0405));
            assert!(!framing.advance(&[7, 8]));
            assert_eq!((framing.partial, framing.remaining), (PREFIX + 2, 0x0203_0403));
        }
    }

    #[test]
    fn framing_follows_messages_split_and_joined_anywhere() {
        let stream = [message(3, 3), message(0, 0), message(10, 10)].concat();
        let ends = [PREFIX + 3, 2 * PREFIX + 3, stream.len()];
        for width in 1..=stream.len() {
            let mut framing = Framing::empty();
            let mut seen = 0;
            let mut last_end = 0;
            for chunk in stream.chunks(width) {
                seen += chunk.len();
                let previous = last_end;
                last_end = ends.into_iter().rev().find(|&end| end <= seen).unwrap_or(0);
                assert_eq!(framing.advance(chunk), last_end > previous, "{width} at {seen}");
                assert_eq!(framing.partial, seen - last_end, "{width} at {seen}");
            }
            assert_eq!((framing.partial, framing.remaining), (0, 0), "{width}");
        }
        let mut framing = Framing::empty();
        assert!(framing.advance(&[message(3, 3), message(u32::MAX, 2)].concat()));
        assert_eq!((framing.partial, framing.remaining), (PREFIX + 2, u32::MAX as usize - 2));
    }

    #[tokio::test(start_paused = true)]
    async fn a_message_is_charged_as_it_arrives_released_when_taken_and_refused_when_it_stalls() {
        let node = MemoryBudget::new(1 << 24);
        let memory = RequestMemory::admitted(&node);
        // The second message declares 2 GiB and is charged for the bytes it sent.
        let mut body = metered(&memory, vec![message(5, 5), message(1 << 31, 100)]);
        assert!(next(&mut body).await.unwrap().is_ok());
        assert_eq!(node.used_bytes(), PREFIX + 5);
        assert!(next(&mut body).await.unwrap().is_ok());
        assert_eq!(node.used_bytes(), PREFIX + 100);
        assert_eq!(next(&mut body).await.unwrap().unwrap_err().code(), tonic::Code::DeadlineExceeded);
        drop(body);
        assert_eq!(node.used_bytes(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_whose_first_message_never_starts_is_refused() {
        let memory = RequestMemory::admitted(&MemoryBudget::new(1 << 20));
        for frames in [vec![], vec![Vec::new()]] {
            let mut body = metered(&memory, frames);
            let refused = loop {
                if let Err(refused) = next(&mut body).await.unwrap() { break refused; }
            };
            assert_eq!(refused.code(), tonic::Code::DeadlineExceeded);
        }
        let watch = http::Request::new(Body::new(Unfinished(VecDeque::new())));
        let mut watch = memory.meter(watch, true, rtdb_effects::system::monotonic()).into_body();
        assert!(tokio::time::timeout(10 * STALL, next(&mut watch)).await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_stream_between_messages_may_stay_silent() {
        let memory = RequestMemory::admitted(&MemoryBudget::new(1 << 20));
        let mut body = metered(&memory, vec![message(5, 5)]);
        assert!(next(&mut body).await.unwrap().is_ok());
        assert!(tokio::time::timeout(10 * STALL, next(&mut body)).await.is_err());
    }

    #[tokio::test]
    async fn unadmitted_messages_leave_memory_for_admitted_work_and_for_small_messages() {
        let node = MemoryBudget::new(64 << 20);
        let memory = RequestMemory::unadmitted(&node, 1 << 20);
        let mut held = Vec::new();
        let refused = loop {
            let mut body = metered(&memory, vec![message(1 << 20, 1 << 19)]);
            match next(&mut body).await.unwrap() {
                Ok(_) => held.push(body),
                Err(refused) => break refused,
            }
        };
        assert_eq!(refused.code(), tonic::Code::ResourceExhausted);
        assert!(node.used_bytes() <= node.limit_bytes() / 4);
        let mut small = metered(&memory, vec![message(100, 100)]);
        assert!(next(&mut small).await.unwrap().is_ok());
    }
}
