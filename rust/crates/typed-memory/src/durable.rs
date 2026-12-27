//! Passive single-writer journal, shared by standalone and hosted-in-process databases.
//! A sequence counts decisions, including decisions that leave the cut unchanged.
use std::io::{self, Read, Write};

use rtdb_value::codec::{CanonicalCodec, image, read_image};

#[path = "durable/checkpoint/checkpoint_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod checkpoint_step;
#[path = "durable_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod durable_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod wal;

const HEADER: usize = 56;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

macro_rules! require {
    ($condition:expr, $message:literal $(,)?) => {
        if !$condition { return Err(invalid($message).into()); }
    };
}

mod checkpoint;
pub mod decisions;
pub use checkpoint::{Mirror, MirrorDirectory, Rotation, initialize};
use checkpoint::{Opening, Restored};
mod writer;
pub use writer::{
    GroupCompletion, Installed, LocalSubmission, PendingReply, Projection, Published, Recovery, DurableSession, ReplyTurn,
    Submission, SubmissionKind, Transition,
};
mod maintenance;
pub use maintenance::{ExpiryPage, SweepFailure, Swept};
mod local;
pub use local::LocalDatabase;
pub use local::family::{FamilyDirectory, FamilyMetadata, FamilyState, LocalFamily, ManagedFamilyDirectory};

// IEEE CRC-32. Protect the length independently so a flipped length cannot
// turn a complete record into an apparently incomplete final write.
#[allow(clippy::indexing_slicing, reason = "A byte indexes a table of 256 entries.")]
fn crc(seed: u32, bytes: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut i = 0;
        while i < 256 {
            let mut c = i as u32;
            let mut bit = 0;
            while bit < 8 {
                c = durable_w29_step::divide_bit(c);
                bit += 1;
            }
            table[i] = c;
            i += 1;
        }
        table
    };
    !bytes
        .iter()
        .fold(!seed, |c, b| durable_w29_step::divide_byte(c, TABLE[durable_w29_step::table_slot(c, *b)]))
}

/// What stands before `body` in the frame of the decision `sequence`.
fn head(sequence: u64, position: u64, digest: [u8; 32], body: &[u8]) -> Vec<u8> {
    let sequence = sequence.to_le_bytes();
    let size = sequence.len() + body.len();
    let mut bytes = image(&stored::FrameHeader {
        size: (size as u64).to_le_bytes(),
        position: position.to_le_bytes(),
        digest,
        payload_crc: crc(crc(0, &sequence), body).to_le_bytes(),
    });
    bytes.extend_from_slice(&crc(0, &bytes).to_le_bytes());
    bytes.extend_from_slice(&sequence);
    bytes
}


/// The native position and commitment after applying one durable decision.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Stamp {
    pub position: u64,
    pub digest: [u8; 32],
}

impl<F: wal::Medium> wal::Log<F> {
    pub fn decide(&mut self, stamp: Stamp, body: &[u8]) -> Result<(), wal::Stop<F::Error>> {
        let header = head(durable_w29_step::stated_sequence(self.next()), stamp.position, stamp.digest, body);
        self.record(&header, body)
    }
}

pub struct Recovered {
    pub live: std::ops::Range<u64>,
    pub sequence: u64,
}

/// What a replay reads of a payload. Only the body of an uncovered decision is kept.
struct Payload {
    body: Vec<u8>,
    scratch: [u8; 8192],
}

impl Payload {
    /// Reads the whole payload of `frame` and answers the sequence that it states.
    fn take_frame(&mut self, wal: &mut impl Read, frame: &stored::FrameHeader, checkpoint: u64) -> io::Result<u64> {
        let size = u64::from_le_bytes(frame.size);
        let mut sequence = [0; 8];
        let width = wal::read_width(size, 8);
        let read = sequence.get_mut(..width as usize).ok_or_else(|| invalid("a WAL sequence has eight bytes"))?;
        wal.read_exact(read)?;
        let checksum = crc(0, read);
        let number = u64::from_le_bytes(sequence);
        let remaining = durable_w29_step::behind_sequence(size, width);
        self.body.clear();
        let checksum = if wal::covered(number, checkpoint) {
            self.skim(wal, remaining, checksum)?
        } else {
            self.keep(wal, remaining, checksum)?
        };
        require!(checksum.to_le_bytes() == frame.payload_crc, "invalid WAL payload CRC");
        require!(width == 8, "missing WAL sequence");
        Ok(number)
    }

    /// Even covered frames must pass the full payload CRC. They need neither
    /// a decision-sized allocation nor JSON decoding.
    fn skim(&mut self, wal: &mut impl Read, mut remaining: u64, mut checksum: u32) -> io::Result<u32> {
        while remaining > 0 {
            let count = wal::read_width(remaining, self.scratch.len() as u64);
            let read = self.scratch.get_mut(..count as usize).ok_or_else(|| invalid("a WAL read exceeds its buffer"))?;
            wal.read_exact(read)?;
            checksum = crc(checksum, read);
            remaining -= count;
        }
        Ok(checksum)
    }

    fn keep(&mut self, wal: &mut impl Read, remaining: u64, checksum: u32) -> io::Result<u32> {
        let count = usize::try_from(remaining).map_err(|_| invalid("WAL frame too large"))?;
        self.body.try_reserve(count).map_err(io::Error::other)?;
        self.body.resize(count, 0);
        wal.read_exact(&mut self.body)?;
        Ok(crc(checksum, &self.body))
    }
}

/// The header of the frame that starts at `at` and the end of that frame, or none if the final write is torn there.
fn next_frame(wal: &mut impl Read, at: u64, length: u64) -> io::Result<Option<(stored::FrameHeader, u64)>> {
    let mut header = [0; HEADER];
    let available = wal::read_width(length - at, HEADER as u64) as usize;
    wal.read_exact(header.get_mut(..available).ok_or_else(|| invalid("a WAL header has a fixed length"))?)?;
    if available < HEADER {
        return Ok(None);
    }
    require!(crc(0, &header[..52]).to_le_bytes() == header[52..], "invalid WAL header CRC");
    let frame: stored::FrameHeader = read_image(&header[..52]).map_err(|_| invalid("invalid length"))?;
    let payload = at + HEADER as u64;
    if let Some(end) = wal::frame_end(payload, u64::from_le_bytes(frame.size), length) {
        return Ok(Some((frame, end)));
    }
    // A torn tail is discardable only if the existing bytes
    // can be read. Do not repair through a device error.
    let tail = length - payload;
    let read = io::copy(&mut wal.take(tail), &mut io::sink())?;
    require!(read == tail, "short WAL tail read");
    Ok(None)
}

fn require_chained(previous: Option<u64>, number: u64, checkpoint: u64) -> io::Result<()> {
    match wal::chain(previous, number, checkpoint) {
        wal::Chain::Continuous => Ok(()),
        wal::Chain::Noncontiguous => Err(invalid("noncontiguous WAL")),
        wal::Chain::MissingPrefix => Err(invalid("missing WAL decisions")),
    }
}

fn require_stamped(stamp: Stamp, frame: &stored::FrameHeader) -> io::Result<()> {
    require!(
        wal::stamp_matches(stamp.position, stamp.digest, u64::from_le_bytes(frame.position), frame.digest),
        "divergent durable decision"
    );
    Ok(())
}

/// Decode only uncovered decisions. The callback computes the observed stamp
/// independently. On any failure discard the entire candidate before serving.
pub fn replay<E: From<io::Error>>(
    mut wal: impl Read,
    length: u64,
    checkpoint: u64,
    mut apply: impl FnMut(&[u8]) -> Result<Stamp, E>,
) -> Result<Recovered, E> {
    let mut live = 0..0;
    let mut previous: Option<u64> = None;
    let mut payload = Payload { body: Vec::new(), scratch: [0; 8192] };
    // Under the directory lock the file length is fixed. Only a fragment
    // at that boundary is torn. An earlier short read is an I/O failure.
    while live.end < length {
        let Some((frame, end)) = next_frame(&mut wal, live.end, length)? else { break };
        let number = payload.take_frame(&mut wal, &frame, checkpoint)?;
        require_chained(previous, number, checkpoint)?;
        previous = Some(number);
        let covered = wal::covered(number, checkpoint);
        live = durable_w29_step::live_start(covered, live.start, end)..end;
        if !covered {
            require_stamped(apply(&payload.body)?, &frame)?;
        }
    }
    Ok(Recovered { live, sequence: wal::recovered_sequence(previous, checkpoint) })
}

/// The host owns the checkpoint tag and opaque metadata. The standalone
/// profile leaves the host key field empty and obtains its key from the caller.
pub struct Checkpoint<'a> {
    pub database: [u8; 16],
    pub host_key: [u8; 32],
    pub metadata: &'a [u8],
    pub image: &'a [u8],
}

impl<'a> Checkpoint<'a> {
    pub fn write(&self, format: &[u8; 8], mut output: impl Write) -> io::Result<()> {
        let header = image(&stored::CheckpointHeader {
            format: *format, database: self.database, host_key: self.host_key,
            metadata_size: (self.metadata.len() as u64).to_le_bytes(),
        });
        let mut checksum = 0;
        for part in [header.as_slice(), self.metadata, self.image] {
            checksum = crc(checksum, part);
            output.write_all(part)?;
        }
        output.write_all(&checksum.to_le_bytes())
    }

    pub fn read(format: &[u8; 8], bytes: &'a [u8]) -> io::Result<Self> {
        let end = checkpoint_step::after(bytes.len(), bytes.starts_with(format))
            .ok_or_else(|| invalid("invalid durable checkpoint"))?;
        let (body, footer) = bytes.split_at(end);
        require!(crc(0, body).to_le_bytes() == footer, "invalid checkpoint CRC");
        let (header, body) = stored::CheckpointHeader::restore(body).map_err(|_| invalid("invalid checkpoint header"))?;
        let stored::CheckpointHeader { database, host_key, metadata_size, .. } = header;
        let size = u64::from_le_bytes(metadata_size);
        let length = usize::try_from(size).map_err(|_| invalid("checkpoint metadata too large"))?;
        let (metadata, image) = body.split_at_checked(length).ok_or_else(|| invalid("incomplete checkpoint"))?;
        Ok(Self { database, host_key, metadata, image })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(bytes: &mut Vec<u8>, sequence: u64, position: u64, digest: [u8; 32], body: &[u8]) {
        bytes.extend(head(sequence, position, digest, body));
        bytes.extend(body);
    }

    #[test]
    fn durable_prefixes_have_exact_width_and_preserve_the_tail() -> io::Result<()> {
        let stamp = stored::CheckpointSequence { sequence: checkpoint_step::stamped(0x8877_6655_4433_2211) };
        let mut metadata = image(&stamp);
        assert_eq!(metadata, 0x8877_6655_4433_2211_u64.to_le_bytes());
        for n in 0..8 {
            assert!(stored::CheckpointSequence::restore(&metadata[..n]).is_err());
        }
        metadata.extend_from_slice(&[42, 43]);
        let (sequence, tail) = stored::CheckpointSequence::restore(&metadata).unwrap();
        assert_eq!(checkpoint_step::unstamped(sequence.sequence), 0x8877_6655_4433_2211);
        assert_eq!(tail, &[42, 43]);

        let checkpoint = Checkpoint { database: [2; 16], host_key: [3; 32], metadata: &[4, 5], image: &[6] };
        let mut bytes = Vec::new();
        checkpoint.write(&[1; 8], &mut bytes)?;
        assert_eq!(&bytes[..64], &[&[1; 8][..], &[2; 16], &[3; 32], &2u64.to_le_bytes()].concat());
        let restored = Checkpoint::read(&[1; 8], &bytes)?;
        assert_eq!(restored.metadata, checkpoint.metadata);
        assert_eq!(restored.image, checkpoint.image);
        assert!(stored::CheckpointHeader::restore(&bytes[..63]).is_err());

        let prefix = head(7, 9, [8; 32], &[1, 2]);
        let frame: stored::FrameHeader = read_image(&prefix[..52]).unwrap();
        assert_eq!(u64::from_le_bytes(frame.size), 10);
        assert_eq!(u64::from_le_bytes(frame.position), 9);
        assert_eq!(frame.digest, [8; 32]);
        let payload = [&7u64.to_le_bytes()[..], &[1, 2]].concat();
        let fields = [&10u64.to_le_bytes()[..], &9u64.to_le_bytes(), &[8; 32], &crc(0, &payload).to_le_bytes()].concat();
        assert_eq!(prefix, [fields.as_slice(), &crc(0, &fields).to_le_bytes(), &7u64.to_le_bytes()].concat());
        assert_eq!(image(&frame), prefix[..52]);
        assert!(read_image::<stored::FrameHeader>(&prefix[..53]).is_err());
        Ok(())
    }

    #[test]
    fn standalone_checkpoints_exclude_foreign_owners_and_host_state() {
        let id = [1; 16];
        let mut other = id;
        other[15] ^= 1;
        let mut hosted = [0; 32];
        hosted[31] = 1;
        assert!(wal::local_checkpoint(id, id, [0; 32], 0));
        assert!(!wal::local_checkpoint(other, id, [0; 32], 0));
        assert!(!wal::local_checkpoint(id, id, hosted, 0));
        assert!(!wal::local_checkpoint(id, id, [0; 32], 1));
        assert!(!wal::same_database(other, id));
    }

    #[test]
    fn replay_requires_the_position_and_digest_of_every_live_frame() {
        let mut bytes = Vec::new();
        frame(&mut bytes, 1, 7, [1; 32], &[1]);
        frame(&mut bytes, 2, 7, [2; 32], &[2]);
        let recover = |second: Stamp| {
            replay::<io::Error>(&bytes[..], bytes.len() as u64, 0, |body| {
                Ok(if body == [1] { Stamp { position: 7, digest: [1; 32] } } else { second })
            }).map(|state| state.sequence).map_err(|error| error.to_string())
        };
        assert_eq!(recover(Stamp { position: 7, digest: [2; 32] }), Ok(2));
        assert_eq!(recover(Stamp { position: 8, digest: [2; 32] }), Err("divergent durable decision".into()));
        let mut changed = [2; 32];
        changed[31] ^= 1;
        assert_eq!(recover(Stamp { position: 7, digest: changed }), Err("divergent durable decision".into()));
    }

    #[test]
    fn replay_validates_covered_sequences_before_advancing() {
        let recover = |numbers: &[u64], checkpoint| {
            let mut bytes = Vec::new();
            for &number in numbers {
                frame(&mut bytes, number, 0, [0; 32], &[]);
            }
            replay::<io::Error>(&bytes[..], bytes.len() as u64, checkpoint, |_| {
                Ok(Stamp { position: 0, digest: [0; 32] })
            }).map(|state| state.sequence).map_err(|error| error.to_string())
        };
        assert_eq!(recover(&[], 3), Ok(3));
        assert_eq!(recover(&[1, 2], 3), Ok(3));
        assert_eq!(recover(&[4], 3), Ok(4));
        assert_eq!(recover(&[u64::MAX], u64::MAX), Ok(u64::MAX));
        assert_eq!(recover(&[0], 3), Err("noncontiguous WAL".into()));
        assert_eq!(recover(&[1, 3], 3), Err("noncontiguous WAL".into()));
        assert_eq!(recover(&[5], 3), Err("missing WAL decisions".into()));
    }

    #[test]
    fn fragmented_wal_checks_covered_bytes_and_preserves_live_bounds() -> io::Result<()> {
        let mut bytes = Vec::new();
        frame(&mut bytes, 1, 0, [0; 32], &vec![7; 16_385]);
        let start = bytes.len();
        let body = [1];
        frame(&mut bytes, 2, 4, [0; 32], &body);
        let end = bytes.len();
        let mut torn = [0; HEADER];
        torn[..8].copy_from_slice(&u64::MAX.to_le_bytes());
        let checksum = crc(0, &torn[..52]);
        torn[52..].copy_from_slice(&checksum.to_le_bytes());
        bytes.extend_from_slice(&torn);
        bytes.push(1);
        let length = bytes.len() as u64;
        for split in [1, 55, 59, 8193, start + 5, start + 63, end - 1, end + 52] {
            let reader = bytes[..split].chain(&bytes[split..]);
            let replay = replay::<io::Error>(reader, length, 1, |payload| {
                assert_eq!(payload, body);
                Ok(Stamp { position: 4, digest: [0; 32] })
            })?;
            assert_eq!(replay.live, start as u64..end as u64);
            assert_eq!(replay.sequence, 2);
        }
        let replay = |wal: &[u8], length, checkpoint| {
            super::replay::<io::Error>(wal, length, checkpoint, |_| Ok(Stamp { position: 4, digest: [0; 32] }))
        };
        assert!(replay(&bytes[..bytes.len() - 1], length, 1).is_err());
        bytes[start - 1] ^= 1;
        let error = replay(&bytes, length, 1)
            .err()
            .expect("accepted covered corruption");
        assert_eq!(error.to_string(), "invalid WAL payload CRC");

        bytes.clear();
        frame(&mut bytes, u64::MAX, 0, [0; 32], &[]);
        frame(&mut bytes, 0, 0, [0; 32], &[]);
        let error = replay(&bytes, bytes.len() as u64, u64::MAX)
            .err()
            .expect("accepted sequence wrap");
        assert_eq!(error.to_string(), "noncontiguous WAL");
        Ok(())
    }
}

/// Synchronous publication port for a locked directory. A replacement must
/// sync a fresh file, rename it, then sync the directory before returning.
pub trait Directory {
    type File: Read + Write + wal::Medium<Error = io::Error>;

    fn sync_directory(&self) -> io::Result<()>;
    fn position(&self, file: &mut Self::File, offset: u64) -> io::Result<()>;
    fn replace(&self, name: &str, write: impl FnOnce(&mut Self::File) -> io::Result<()>) -> io::Result<Self::File>;

    fn install(&self, format: &[u8; 8], checkpoint: Checkpoint<'_>) -> io::Result<()> {
        self.replace("checkpoint.bin", |out| checkpoint.write(format, out)).map(drop)
    }

    /// Reissue every live byte. After an uncertain sync, reading bytes from
    /// the page cache and syncing the old descriptor alone can lose a decision.
    fn recover<E: From<io::Error>>(
        &self, mut file: Self::File, length: u64, checkpoint: u64,
        apply: impl FnMut(&[u8]) -> Result<Stamp, E>,
    ) -> Result<wal::Log<Self::File>, E> {
        use wal::Medium;
        let recovered = replay(io::BufReader::new(&mut file), length, checkpoint, apply)?;
        self.sync_directory()?;
        if length > 0 {
            self.position(&mut file, recovered.live.start)?;
            let count = recovered.live.end - recovered.live.start;
            file = self.replace("wal", |replacement| {
                let copied = io::copy(&mut file.take(count), replacement)?;
                require!(copied == count, "short WAL rotation copy");
                Ok(())
            })?;
        }
        file.barrier()?;
        Ok(wal::Log::opened(file, recovered.sequence))
    }
}
