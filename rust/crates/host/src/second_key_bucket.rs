//! The second bucket of the key home, as this process sees it.
//!
//! A new key counts only once this bucket holds it. While its region is out of reach no key is confirmed, and each writer stops
//! at its next new key: the next segment, the next 4096 records, the next flush. So this file says early that it does not answer.

#[path = "second_key_bucket_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod second_key_bucket_step;

use std::{sync::{Arc, atomic::{AtomicU64, Ordering}}, time::Duration};

use bytes::Bytes;
use bijection_effects::{Monotonic, Tick};
use logkeeper_contract::{BoxFuture};
use logkeeper_proto::{Bucket, BucketListPage, Condition, Objects, RegisterError, Tag, TaggedObject, Versioning};
use parking_lot::Mutex;

type Reply<'a, T> = BoxFuture<'a, std::result::Result<T, RegisterError>>;

/// How often [`probe`] asks. A quiet Cell makes no key for hours, so its own requests would show nothing.
fn probe_every() -> Duration { Duration::from_secs(second_key_bucket_step::probe_interval_seconds()) }
/// How long one question of [`probe`] may take.
fn probe_limit() -> Duration { Duration::from_secs(second_key_bucket_step::probe_limit_seconds()) }

/// Passive Object: passes every request on to the bucket and keeps what its replies say about it.
pub struct SecondKeyBucket {
    bucket: Arc<dyn Bucket>,
    monotonic: Arc<dyn Monotonic>,
    failures: AtomicU64,
    answered: Mutex<Tick>,
}

/// What the replies so far say.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SecondBucketReading {
    /// Requests that failed or got no answer, since the process started.
    pub(crate) failures: u64,
    /// The time since the last answer, or since the bucket was opened.
    pub(crate) silent: Duration,
}

impl SecondKeyBucket {
    pub(crate) fn new(bucket: Arc<dyn Bucket>, monotonic: Arc<dyn Monotonic>) -> Self {
        let (failures, answered) = second_key_bucket_step::opened(monotonic.now());
        Self { bucket, monotonic, failures: AtomicU64::new(failures), answered: Mutex::new(answered) }
    }

    pub(crate) fn reading(&self) -> SecondBucketReading {
        let answered = *self.answered.lock();
        let failures = self.failures.load(Ordering::Relaxed);
        let nanos = self.monotonic.now().saturating_duration_since(answered).as_nanos();
        let silent = Duration::new(second_key_bucket_step::seconds_part(nanos), second_key_bucket_step::nanos_part(nanos));
        SecondBucketReading { failures, silent }
    }

    fn note(&self, observation: second_key_bucket_step::Observation) {
        match observation {
            second_key_bucket_step::Observation::Answered => *self.answered.lock() = self.monotonic.now(),
            second_key_bucket_step::Observation::Failed(count) => { self.failures.fetch_add(count, Ordering::Relaxed); }
        }
    }

    fn noted<'a, T: Send + 'a>(&'a self, reply: Reply<'a, T>) -> Reply<'a, T> {
        Box::pin(async move {
            let reply = reply.await;
            let refused = second_key_bucket_step::refusal(reply.as_ref());
            self.note(second_key_bucket_step::observation(answers(refused)));
            reply
        })
    }
}

/// Whether the bucket did what was asked. A failed condition is an answer: the bucket compared it.
fn answers(refused: Option<&RegisterError>) -> bool {
    let lost = match refused {
        None => None,
        Some(RegisterError::Lost) => Some(true),
        Some(
            RegisterError::Busy | RegisterError::Ambiguous | RegisterError::Failed(_) | RegisterError::Refused { .. }
            | RegisterError::Denied { .. } | RegisterError::Unprovisioned { .. },
        ) => Some(false),
    };
    second_key_bucket_step::answers(lost)
}

/// Asks the bucket for its versioning at a steady pace until it is dropped. Each node may read that already, and it writes
/// nothing.
pub(crate) async fn probe(second: Arc<SecondKeyBucket>) {
    loop {
        tokio::select! {
            biased;
            _ = second.versioning() => {}
            () = second.monotonic.sleep(probe_limit()) => second.note(second_key_bucket_step::timeout_observation()),
        }
        second.monotonic.sleep(probe_every()).await;
    }
}

impl Objects for SecondKeyBucket {
    fn get<'a>(&'a self, key: &'a str) -> Reply<'a, Option<(Bytes, Tag)>> { self.noted(self.bucket.get(key)) }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> Reply<'a, Tag> {
        self.noted(self.bucket.put_if(key, bytes, condition))
    }

    fn get_if_changed<'a>(&'a self, key: &'a str, known: Option<&'a Tag>) -> Reply<'a, TaggedObject> {
        self.noted(self.bucket.get_if_changed(key, known))
    }
}

impl Bucket for SecondKeyBucket {
    fn name(&self) -> &str { self.bucket.name() }

    fn versioning(&self) -> Reply<'_, Versioning> { self.noted(self.bucket.versioning()) }

    /// The label of the marker reaches the bucket only through this call.
    fn put_retired<'a>(&'a self, key: &'a str, condition: Condition) -> Reply<'a, Tag> {
        self.noted(self.bucket.put_retired(key, condition))
    }

    fn list<'a>(&'a self, prefix: &'a str) -> Reply<'a, Vec<String>> { self.noted(self.bucket.list(prefix)) }

    fn list_sizes<'a>(&'a self, prefix: &'a str) -> Reply<'a, Vec<(String, Option<u64>)>> {
        self.noted(self.bucket.list_sizes(prefix))
    }

    fn list_sizes_page<'a>(
        &'a self, prefix: &'a str, after: Option<&'a str>, limit: usize,
    ) -> Reply<'a, BucketListPage> {
        self.noted(self.bucket.list_sizes_page(prefix, after, limit))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    use crate::logkeeper_logs::{RecoveryKeyBucket, RecoveryWrites};

    /// A region that takes requests and never replies.
    struct Unreachable;

    impl Objects for Unreachable {
        fn get<'a>(&'a self, _: &'a str) -> Reply<'a, Option<(Bytes, Tag)>> { Box::pin(std::future::pending()) }
        fn put_if<'a>(&'a self, _: &'a str, _: Bytes, _: Condition) -> Reply<'a, Tag> { Box::pin(std::future::pending()) }
    }

    impl Bucket for Unreachable {
        fn name(&self) -> &str { "unreachable" }
        fn versioning(&self) -> Reply<'_, Versioning> { Box::pin(std::future::pending()) }
        fn list<'a>(&'a self, _: &'a str) -> Reply<'a, Vec<String>> { Box::pin(std::future::pending()) }
    }

    fn effects() -> DeterministicEffects { DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap() }

    #[test]
    fn a_refused_write_is_a_failure_and_a_lost_condition_is_an_answer() {
        let det = effects();
        let clock = Arc::clone(det.effects().monotonic());
        det.block_on(async {
            let faults = parking_lot::Mutex::new([("down".to_owned(), RecoveryWrites::default())].into());
            let inner = Arc::new(RecoveryKeyBucket { inner: keyhome::MemoryKeyBucket::new("secondary"), faults });
            let second = SecondKeyBucket::new(inner, Arc::clone(&clock));
            let write = |key| second.put_if(key, Bytes::from_static(b"key"), Condition::Absent);

            clock.sleep(Duration::from_secs(5)).await;
            assert_eq!(write("down").await, Err(RegisterError::Busy));
            assert_eq!(second.reading(), SecondBucketReading { failures: 1, silent: Duration::from_secs(5) });
            write("up").await.unwrap();
            assert_eq!(second.reading(), SecondBucketReading { failures: 1, silent: Duration::ZERO });
            clock.sleep(Duration::from_secs(5)).await;
            assert_eq!(write("up").await, Err(RegisterError::Lost));
            assert_eq!(second.reading(), SecondBucketReading { failures: 1, silent: Duration::ZERO });
        });
    }

    #[test]
    fn a_probe_shows_a_region_that_never_replies_while_no_key_is_made() {
        let det = effects();
        let clock = Arc::clone(det.effects().monotonic());
        det.block_on(async {
            for (bucket, answers) in [
                (Arc::new(keyhome::MemoryKeyBucket::new("secondary")) as Arc<dyn Bucket>, true),
                (Arc::new(Unreachable) as Arc<dyn Bucket>, false),
            ] {
                let second = Arc::new(SecondKeyBucket::new(bucket, Arc::clone(&clock)));
                tokio::select! {
                    () = probe(Arc::clone(&second)) => {}
                    () = clock.sleep(Duration::from_secs(120)) => {}
                }
                let reading = second.reading();
                assert_eq!(reading.failures == 0, answers, "{reading:?}");
                assert_eq!(reading.silent <= probe_every(), answers, "{reading:?}");
            }
        });
    }
}
