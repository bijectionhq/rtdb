# RTDB media scrubber

`BitrotScrubber` checks immutable bytes throughout a caller-managed retention
period. Register each sealed segment or frozen file with a unique numeric version ID,
the SHA-256 of the **entire stored object**, its byte length and a priority.
Obtain lengths and hashes from an authenticated inventory independent of the
media and repair source. Never register a live, growing WAL under a fixed ID.

## Running a sweep

The caller supplies scheduling, Unix microseconds, media, replica or
parity recovery, signing keys and durable
storage for events and certificates. The library starts no threads.

```rust
use rtdb_bitrot_scrubber::{BitrotScrubber, RepairSource, ScrubMedia};
use ed25519_dalek::SigningKey;

fn scrub_archive(
    media: &mut impl ScrubMedia,
    replicas: &mut impl RepairSource,
    expected_sha256: [u8; 32],
    signer: &SigningKey,
    now_us: u64,
) -> Result<(), rtdb_bitrot_scrubber::ScrubError> {
    let mut scrubber = BitrotScrubber::new();
    let size = 1_048_576;
    scrubber.register_segment(37, expected_sha256, size, 1)?;
    let inventory = scrubber.inventory_sha256();
    let report = scrubber.run_paced_tick(media, replicas, 4 * size, now_us);
    assert!(report.bytes_charged <= 4 * size);
    let proof = scrubber.issue_scrub_certificate(signer, now_us)?;
    proof.verify(&signer.verifying_key(), inventory)
}
```

Keep the scrubber between ticks. New objects go first, then the least
recently attempted tick. Larger priorities and then smaller IDs break ties.
Equal timestamps still rotate fairly. A backward clock produces a
`ClockRegressed` event without I/O. A tick attempts an object at most once.
A failed attempt rotates but invalidates any previous success for that ID.

### Budget and repair

Allow **at least four times the largest segment length** for full coverage.
A 1 MiB segment needs 4 MiB available before the initial read. A good read
costs 1 MiB. A repair can also fetch 1 MiB, write 1 MiB and read back 1 MiB.
Every attempted transfer costs its full registered size, even on failure.
The unused allowance goes to subsequent reads in the same tick.
`deferred_budget` gives the full allowance needed by the oldest deferred
object. A segment larger than the whole tick can accommodate stays queued
while smaller eligible segments proceed. If only the remainder is too
small, the tick stops.

The budget measures payload at the two ports. Adapters must bound each
transfer, reject trailing data and account separately for device overhead,
retries and any additional shard traffic. Use independently identified,
bounded immutable extents for objects too large to buffer in one transfer.

A length or digest mismatch emits `CorruptSegmentDetected`. An unreadable
object emits `SegmentReadFailed`. Both immediately request recovery. The
scrubber checks the candidate against the original length and SHA-256
before any write. The media adapter must atomically restore only the
physical copy, preserve the original identity, seal, retention and holds,
and serve a fresh read from the repaired medium. Only a matching read-back
counts as a heal. Any failed step emits `UnrecoverableMediaLoss` with its
reason. Persist and escalate this event even if a later retry succeeds.

## Reviewing evidence

`issue_scrub_certificate` refuses an empty inventory, incomplete coverage,
known loss or an issue time earlier than the last tick. The certificate
counts each registered segment once. Its repair count spans this scrubber's
lifetime. `oldest_verified_at_us` is the minimum of the latest successful
checks. Issuing another certificate alone never refreshes that time.
A restart requires registering the authenticated inventory and checking
all objects again.

Use `SignedScrubCertificate::verify` with an independently pinned Ed25519
key and inventory digest. Check freshness against trusted time and the
required sweep interval. The signed fields survive a JSON round trip.
All integers in both hash inputs are unsigned 64-bit big-endian values.

- The inventory hash uses SHA-256 over `rtdb.scrub.inventory.v1`, one
  zero byte, then each ID, byte length and raw 32-byte digest in ascending
  ID order. Scheduling priority does not affect identity.
- Ed25519 signs the SHA-256 of `rtdb.scrub.certificate.v1`, one zero
  byte, the raw inventory hash, issue time, segment count, byte count,
  repairs, unresolved losses (zero) and oldest verification time, in order.

This evidence covers media integrity at the recorded checks. Retention
enforcement, authorized physical repair, rollback protection and regulatory
compliance remain with the deployment. Never restore erased content or
destroyed keys.

The [integration cases](tests/bitrot_scrubber.rs) exercise 50 objects,
single-bit changes in IDs 12 and 37, a corrupt replica, failed writes and
read-backs, pacing, retries and certificate tampering.
