#![forbid(unsafe_code)]

use std::{collections::BTreeMap, error::Error};

use rtdb_bitrot_scrubber::{
    BitrotScrubber, LossReason, RepairSource, ScrubError, ScrubEvent, ScrubMedia, SegmentId,
    SignedScrubCertificate,
};
use ed25519_dalek::SigningKey;
use sha2::{Digest, Sha256};

#[derive(Default)]
enum WriteMode {
    #[default]
    Restore,
    Fail,
    AcknowledgeWithoutWriting,
    LoseAfterWriting,
}

#[derive(Default)]
struct Media {
    objects: BTreeMap<SegmentId, Vec<u8>>,
    reads: Vec<SegmentId>,
    writes: Vec<SegmentId>,
    mode: WriteMode,
    transferred: u64,
}

impl ScrubMedia for Media {
    type Error = ();

    fn read_segment(&mut self, id: SegmentId, byte_len: u64) -> Result<Vec<u8>, ()> {
        self.reads.push(id);
        let bytes = self.objects.get(&id).ok_or(())?;
        assert!((bytes.len() as u64) <= byte_len);
        self.transferred += bytes.len() as u64;
        Ok(bytes.clone())
    }

    fn write_repaired_segment(&mut self, id: SegmentId, bytes: &[u8]) -> Result<(), ()> {
        self.writes.push(id);
        self.transferred += bytes.len() as u64;
        match self.mode {
            WriteMode::Restore => {
                self.objects.insert(id, bytes.to_vec());
            },
            WriteMode::Fail => return Err(()),
            WriteMode::AcknowledgeWithoutWriting => {},
            WriteMode::LoseAfterWriting => {
                self.objects.remove(&id);
            },
        }
        Ok(())
    }
}

#[derive(Default)]
struct Replicas {
    objects: BTreeMap<SegmentId, Vec<u8>>,
    fetches: Vec<SegmentId>,
    transferred: u64,
}

impl RepairSource for Replicas {
    type Error = ();

    fn fetch_verified_replacement(
        &mut self,
        id: SegmentId,
        _expected_sha256: [u8; 32],
        byte_len: u64,
    ) -> Result<Vec<u8>, ()> {
        self.fetches.push(id);
        let bytes = self.objects.get(&id).ok_or(())?;
        assert!((bytes.len() as u64) <= byte_len);
        self.transferred += bytes.len() as u64;
        Ok(bytes.clone())
    }
}

fn fixture(
    entries: impl IntoIterator<Item = (SegmentId, usize, u8)>,
) -> (BitrotScrubber, Media, Replicas) {
    let mut scrubber = BitrotScrubber::new();
    let mut media = Media::default();
    let mut copies = Replicas::default();
    for (id, len, priority) in entries {
        let bytes = vec![id as u8; len];
        scrubber
            .register_segment(id, Sha256::digest(&bytes).into(), len as u64, priority)
            .unwrap();
        media.objects.insert(id, bytes.clone());
        copies.objects.insert(id, bytes);
    }
    (scrubber, media, copies)
}

#[test]
fn fifty_segments_two_single_bit_flips_and_portable_certificate() -> Result<(), Box<dyn Error>> {
    let (mut scrubber, mut media, mut copies) = fixture((1..=50).map(|id| (id, 256, 1)));
    let inventory = scrubber.inventory_sha256();
    let signer = SigningKey::from_bytes(&[7; 32]);
    media.objects.get_mut(&12).unwrap()[0] ^= 1;
    media.objects.get_mut(&37).unwrap()[255] ^= 0x80;

    let budget = 1024;
    for id in 1..=50 {
        let before = media.transferred + copies.transferred;
        let tick = scrubber.run_paced_tick(&mut media, &mut copies, budget, 100 + id);
        let actual = media.transferred + copies.transferred - before;
        assert_eq!(tick.bytes_charged, actual);
        assert!(actual <= budget);
        assert_eq!(tick.segments_verified, 1);
        assert_eq!(tick.bytes_verified, 256);
        assert_eq!(tick.unrecoverable_count, 0);
        assert_eq!(media.reads.last(), Some(&id));
        if id == 12 || id == 37 {
            assert_eq!(actual, budget);
            assert_eq!(tick.corruptions_healed, 1);
            assert_eq!(
                tick.events,
                [
                    ScrubEvent::CorruptSegmentDetected { segment_id: id },
                    ScrubEvent::CorruptionHealed { segment_id: id },
                ]
            );
        } else {
            assert_eq!(actual, 256);
            assert!(tick.events.is_empty());
        }
    }
    assert_eq!(media.reads.len(), 52);
    assert_eq!(copies.fetches, [12, 37]);
    assert_eq!(media.writes, [12, 37]);
    assert_eq!(media.objects, copies.objects);

    let certificate = scrubber.issue_scrub_certificate(&signer, 151)?;
    assert_eq!(certificate.segments_verified, 50);
    assert_eq!(certificate.bytes_verified, 50 * 256);
    assert_eq!(certificate.corruptions_healed, 2);
    assert_eq!(certificate.unrecoverable_count, 0);
    assert_eq!(certificate.oldest_verified_at_us, 101);
    assert_eq!(certificate.issued_at_us, 151);
    let json = serde_json::to_vec(&certificate)?;
    let mut decoded: SignedScrubCertificate = serde_json::from_slice(&json)?;
    let key = signer.verifying_key();
    decoded.verify(&key, inventory)?;
    assert!(decoded
        .verify(&SigningKey::from_bytes(&[8; 32]).verifying_key(), inventory)
        .is_err());
    assert!(decoded.verify(&key, [0; 32]).is_err());
    decoded.corruptions_healed -= 1;
    assert!(decoded.verify(&key, inventory).is_err());
    decoded = certificate;
    decoded.signature.pop();
    assert!(decoded.verify(&key, inventory).is_err());

    // Clean reads free the unused repair allowance within the same tick.
    let next = scrubber.run_paced_tick(&mut media, &mut copies, 6 * 256, 152);
    assert_eq!(next.segments_verified, 3);
    assert_eq!(&media.reads[52..], &[1, 2, 3]);
    let renewed = scrubber.issue_scrub_certificate(&signer, 152)?;
    assert_eq!(renewed.oldest_verified_at_us, 104);
    assert_eq!(renewed.bytes_verified, 50 * 256);
    assert_eq!(renewed.corruptions_healed, 2);
    Ok(())
}

#[test]
fn tampered_replica_never_reaches_media_and_loss_revokes_coverage() -> Result<(), Box<dyn Error>> {
    let (mut scrubber, mut media, mut copies) = fixture([(12, 8, 1), (37, 8, 1)]);
    let signer = SigningKey::from_bytes(&[2; 32]);
    let initial = scrubber.run_paced_tick(&mut media, &mut copies, 40, 1);
    assert_eq!(initial.segments_verified, 2);
    scrubber.issue_scrub_certificate(&signer, 1)?;

    media.objects.get_mut(&12).unwrap()[3] ^= 1;
    copies.objects.get_mut(&12).unwrap()[4] ^= 2;
    let damaged = media.objects.clone();
    let loss = scrubber.run_paced_tick(&mut media, &mut copies, 32, 2);
    assert_eq!(
        loss.events,
        [
            ScrubEvent::CorruptSegmentDetected { segment_id: 12 },
            ScrubEvent::UnrecoverableMediaLoss {
                segment_id: 12,
                reason: LossReason::ReplacementMismatch,
            },
        ]
    );
    assert_eq!(loss.bytes_charged, 16);
    assert_eq!(loss.unrecoverable_count, 1);
    assert_eq!(loss.segments_verified, 0);
    assert_eq!(loss.bytes_verified, 0);
    assert_eq!(loss.corruptions_healed, 0);
    assert!(media.writes.is_empty());
    assert_eq!(media.objects, damaged);

    // Scrub the other object without forgetting the outstanding loss.
    let next = scrubber.run_paced_tick(&mut media, &mut copies, 32, 3);
    assert_eq!(next.segments_verified, 1);
    assert_eq!(media.reads.last(), Some(&37));
    assert_eq!(
        scrubber.issue_scrub_certificate(&signer, 3),
        Err(ScrubError::IncompleteCoverage {
            unchecked: 0,
            unrecoverable_count: 1
        })
    );

    copies.objects.get_mut(&12).unwrap()[4] ^= 2;
    let retried = scrubber.run_paced_tick(&mut media, &mut copies, 32, 4);
    assert_eq!(retried.corruptions_healed, 1);
    assert_eq!(media.objects, copies.objects);
    let proof = scrubber.issue_scrub_certificate(&signer, 4)?;
    assert_eq!(proof.oldest_verified_at_us, 3);
    assert_eq!(proof.corruptions_healed, 1);
    Ok(())
}

#[test]
fn missing_data_bad_lengths_and_failed_read_back_never_count_as_healed() {
    let signer = SigningKey::from_bytes(&[3; 32]);
    for (mode, reason, charged) in [
        (WriteMode::Fail, LossReason::WriteFailed, 24),
        (
            WriteMode::AcknowledgeWithoutWriting,
            LossReason::ReadBackMismatch,
            32,
        ),
        (WriteMode::LoseAfterWriting, LossReason::ReadBackFailed, 32),
    ] {
        let (mut scrubber, mut media, mut copies) = fixture([(1, 8, 1)]);
        media.mode = mode;
        media.objects.get_mut(&1).unwrap().pop();
        let tick = scrubber.run_paced_tick(&mut media, &mut copies, 32, 1);
        assert_eq!(
            tick.events,
            [
                ScrubEvent::CorruptSegmentDetected { segment_id: 1 },
                ScrubEvent::UnrecoverableMediaLoss {
                    segment_id: 1,
                    reason
                },
            ]
        );
        assert_eq!(tick.bytes_charged, charged);
        assert_eq!(tick.segments_verified, 0);
        assert_eq!(tick.corruptions_healed, 0);
        assert!(scrubber.issue_scrub_certificate(&signer, 1).is_err());
    }

    let (mut scrubber, mut media, mut copies) = fixture([(1, 8, 1)]);
    media.objects.clear();
    copies.objects.get_mut(&1).unwrap().pop();
    let short = scrubber.run_paced_tick(&mut media, &mut copies, 32, 1);
    assert_eq!(
        short.events,
        [
            ScrubEvent::SegmentReadFailed { segment_id: 1 },
            ScrubEvent::UnrecoverableMediaLoss {
                segment_id: 1,
                reason: LossReason::ReplacementMismatch,
            },
        ]
    );
    copies.objects.clear();
    let absent = scrubber.run_paced_tick(&mut media, &mut copies, 32, 2);
    assert_eq!(
        absent.events.last(),
        Some(&ScrubEvent::UnrecoverableMediaLoss {
            segment_id: 1,
            reason: LossReason::ReplacementUnavailable,
        })
    );
    assert!(media.writes.is_empty());
    assert!(scrubber.issue_scrub_certificate(&signer, 2).is_err());
}

#[test]
fn budget_priority_tied_clocks_and_partial_coverage() -> Result<(), Box<dyn Error>> {
    let signer = SigningKey::from_bytes(&[4; 32]);
    let (mut scrubber, mut media, mut copies) = fixture([(1, 4, 1), (2, 4, 2), (3, 8, 3)]);
    let idle = scrubber.run_paced_tick(&mut media, &mut copies, 15, 5);
    assert_eq!(idle.bytes_charged, 0);
    assert_eq!(idle.deferred_budget, Some(32));
    assert!(media.reads.is_empty());
    for id in [2, 1, 2] {
        let tick = scrubber.run_paced_tick(&mut media, &mut copies, 16, 5);
        assert_eq!(tick.deferred_budget, Some(32));
        assert_eq!(tick.bytes_charged, 4);
        assert_eq!(media.reads.last(), Some(&id));
    }
    assert_eq!(
        scrubber.issue_scrub_certificate(&signer, 5),
        Err(ScrubError::IncompleteCoverage {
            unchecked: 1,
            unrecoverable_count: 0
        })
    );
    let backwards = scrubber.run_paced_tick(&mut media, &mut copies, u64::MAX, 4);
    assert_eq!(backwards.events, [ScrubEvent::ClockRegressed]);
    assert_eq!(backwards.bytes_charged, 0);
    let complete = scrubber.run_paced_tick(&mut media, &mut copies, u64::MAX, 6);
    assert_eq!(complete.segments_verified, 3);
    assert_eq!(media.reads, [2, 1, 2, 3, 1, 2]);
    assert_eq!(
        scrubber.issue_scrub_certificate(&signer, 5),
        Err(ScrubError::ClockRegressed)
    );
    let proof = scrubber.issue_scrub_certificate(&signer, 6)?;
    assert_eq!(proof.oldest_verified_at_us, 6);
    assert_eq!(proof.bytes_verified, 16);
    Ok(())
}

#[test]
fn new_segments_change_the_inventory_and_need_coverage() -> Result<(), ScrubError> {
    let signer = SigningKey::from_bytes(&[6; 32]);
    let key = signer.verifying_key();
    let (mut scrubber, mut media, mut copies) = fixture([(12, 4, 9)]);
    let first = scrubber.run_paced_tick(&mut media, &mut copies, 16, 1);
    assert_eq!(first.segments_verified, 1);
    let proof = scrubber.issue_scrub_certificate(&signer, 1)?;
    let (other, _, _) = fixture([(37, 4, 9)]);
    assert!(proof.verify(&key, other.inventory_sha256()).is_err());

    let bytes = vec![37; 4];
    scrubber.register_segment(37, Sha256::digest(&bytes).into(), 4, 0)?;
    media.objects.insert(37, bytes);
    let (reordered, _, _) = fixture([(37, 4, 9), (12, 4, 0)]);
    let inventory = reordered.inventory_sha256();
    assert_eq!(scrubber.inventory_sha256(), inventory);
    assert!(proof.verify(&key, inventory).is_err());
    assert!(scrubber.issue_scrub_certificate(&signer, 2).is_err());

    let next = scrubber.run_paced_tick(&mut media, &mut copies, 16, 2);
    assert_eq!(next.segments_verified, 1);
    assert_eq!(media.reads, [12, 37]);
    let updated = scrubber.issue_scrub_certificate(&signer, 2)?;
    assert_eq!(updated.oldest_verified_at_us, 1);
    updated.verify(&key, inventory)
}

#[test]
fn immutable_inventory_rejects_bad_lengths_duplicates_and_overflow() -> Result<(), ScrubError> {
    let mut scrubber = BitrotScrubber::new();
    let signer = SigningKey::from_bytes(&[5; 32]);
    assert_eq!(
        scrubber.issue_scrub_certificate(&signer, 0),
        Err(ScrubError::EmptyInventory)
    );
    for size in [0, u64::MAX / 4 + 1] {
        assert_eq!(
            scrubber.register_segment(1, [1; 32], size, 1),
            Err(ScrubError::InvalidLength)
        );
    }
    for id in 1..=4 {
        scrubber.register_segment(id, [1; 32], u64::MAX / 4, 1)?;
    }
    let inventory = scrubber.inventory_sha256();
    assert_eq!(
        scrubber.register_segment(1, [9; 32], 1, 2),
        Err(ScrubError::DuplicateSegment(1))
    );
    assert_eq!(
        scrubber.register_segment(5, [1; 32], 4, 2),
        Err(ScrubError::InventoryTooLarge)
    );
    assert_eq!(scrubber.inventory_sha256(), inventory);
    Ok(())
}
