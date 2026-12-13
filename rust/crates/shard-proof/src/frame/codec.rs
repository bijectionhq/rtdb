//! The placed interpretation of the signed v10 frame bytes.

use std::num::NonZeroU32;

use logkeeper_contract::SegmentId;
use rtdb_history::frame_header::{ControlCommitment, ControlKind, FrameCoordinates, FrameStream};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};

const HEADER_VERSION: u8 = 10;
const CONTINUING: u8 = 1;
const PLACED: u8 = 0x80;
const TIME: u8 = 0x03;
const CONTROL: u8 = 0x08;
const OFFSET: u8 = 0x10;
const SHARD: u8 = 0x20;
const ORDINAL: u8 = 0x40;
const NEGATIVE: u8 = 0x80;
const RESTORE: u8 = 2;
const MARK: u8 = 0x13;
const XACT: u8 = 0x23;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlacedTime {
    Untimed,
    Committed(Timestamp),
    Pending(Timestamp),
    Terminal(Version),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlacedCommitment {
    Restore([u8; 32]),
    Control(ControlCommitment),
}

/// Header fields interpreted only by the shard extension.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlacedFrameHeader {
    pub segment: SegmentId,
    pub digest: [u8; 32],
    pub coordinates: FrameCoordinates,
    pub time: PlacedTime,
    pub commitment: Option<PlacedCommitment>,
    /// The signed R79 placement boundary flag.
    pub placed: bool,
}

impl PlacedFrameHeader {
    /// Reads the original v10 envelope. A reserved coordinate bit, an elided value written explicitly, and a
    /// noncanonical control frame are refused even when the envelope was signed.
    pub fn decode(mut bytes: &[u8]) -> Result<Self> {
        let [version, variant] = take(&mut bytes)?;
        if version != HEADER_VERSION || !(variant == CONTINUING || variant == CONTINUING | PLACED) {
            return Err(malformed());
        }
        let placed = variant & PLACED != 0;
        let segment = SegmentId(u128::from_be_bytes(take(&mut bytes)?));
        let digest = take(&mut bytes)?;
        let [tag] = take(&mut bytes)?;
        if tag & !(TIME | CONTROL | OFFSET | SHARD | ORDINAL | NEGATIVE) != 0
            || tag & (CONTROL | SHARD) == (CONTROL | SHARD)
        {
            return Err(malformed());
        }
        let time = match tag & TIME {
            0 => PlacedTime::Untimed,
            1 => PlacedTime::Committed(Timestamp(i64::from_be_bytes(take(&mut bytes)?))),
            2 => PlacedTime::Pending(Timestamp(i64::from_be_bytes(take(&mut bytes)?))),
            3 => PlacedTime::Terminal(Version(u64::from_be_bytes(take(&mut bytes)?))),
            _ => return Err(malformed()),
        };
        let offset = match (tag & OFFSET != 0, tag & NEGATIVE != 0) {
            (false, false) => 0,
            (false, true) => return Err(malformed()),
            (true, negative) => {
                let magnitude = u64::from_be_bytes(take(&mut bytes)?);
                if magnitude == 0 { return Err(malformed()); }
                if negative {
                    0_i64.checked_sub_unsigned(magnitude).ok_or_else(malformed)?
                } else {
                    i64::try_from(magnitude).map_err(|_| malformed())?
                }
            }
        };
        let stream = if tag & CONTROL != 0 {
            FrameStream::Control
        } else if tag & SHARD != 0 {
            let shard = NonZeroU32::new(u32::from_be_bytes(take(&mut bytes)?))
                .filter(|shard| shard.get() != FrameStream::CONTROL_ORDINAL).ok_or_else(malformed)?;
            let epoch = u64::from_be_bytes(take(&mut bytes)?);
            FrameStream::Shard { shard, epoch, home_epoch: u64::from_be_bytes(take(&mut bytes)?) }
        } else {
            FrameStream::Home
        };
        let ordinal = if tag & ORDINAL == 0 { 0 } else {
            let ordinal = u32::from_be_bytes(take(&mut bytes)?);
            if ordinal == 0 { return Err(malformed()); }
            ordinal
        };
        let commitment = match bytes.split_first() {
            None => None,
            Some((&RESTORE, digest)) if time == PlacedTime::Untimed =>
                Some(PlacedCommitment::Restore(digest.try_into().map_err(|_| malformed())?)),
            Some((&kind, digest)) if matches!(kind, MARK | XACT) => Some(PlacedCommitment::Control(ControlCommitment {
                kind: if kind == MARK { ControlKind::Mark } else { ControlKind::Xact },
                digest: digest.try_into().map_err(|_| malformed())?,
            })),
            _ => return Err(malformed()),
        };
        let header = Self { segment, digest, coordinates: FrameCoordinates { stream, offset, ordinal }, time, commitment, placed };
        header.validate()?;
        Ok(header)
    }

    fn validate(&self) -> Result<()> {
        if self.coordinates.stream == FrameStream::Control {
            let valid = self.placed && match (self.commitment, self.time) {
                (None, PlacedTime::Untimed) => true,
                (Some(PlacedCommitment::Control(ControlCommitment { kind: ControlKind::Mark, .. })),
                    PlacedTime::Untimed | PlacedTime::Committed(_)) => true,
                _ => false,
            };
            if !valid { return Err(malformed()); }
        }
        if matches!(self.commitment, Some(PlacedCommitment::Restore(_))) && self.time != PlacedTime::Untimed {
            return Err(malformed());
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let mut bytes = vec![HEADER_VERSION, if self.placed { CONTINUING | PLACED } else { CONTINUING }];
        bytes.extend(self.segment.0.to_be_bytes());
        bytes.extend(self.digest);
        let FrameCoordinates { stream, offset, ordinal } = self.coordinates;
        let (mut tag, time) = match self.time {
            PlacedTime::Untimed => (0, None),
            PlacedTime::Committed(time) => (1, Some(time.0.to_be_bytes())),
            PlacedTime::Pending(time) => (2, Some(time.0.to_be_bytes())),
            PlacedTime::Terminal(original) => (3, Some(original.0.to_be_bytes())),
        };
        if offset != 0 { tag |= OFFSET; }
        if offset < 0 { tag |= NEGATIVE; }
        if ordinal != 0 { tag |= ORDINAL; }
        match stream {
            FrameStream::Home => {}
            FrameStream::Control => tag |= CONTROL,
            FrameStream::Shard { shard, .. } if shard.get() == FrameStream::CONTROL_ORDINAL => return Err(malformed()),
            FrameStream::Shard { .. } => tag |= SHARD,
        }
        bytes.push(tag);
        if let Some(time) = time { bytes.extend(time); }
        if offset != 0 { bytes.extend(offset.unsigned_abs().to_be_bytes()); }
        if let FrameStream::Shard { shard, epoch, home_epoch } = stream {
            bytes.extend(shard.get().to_be_bytes());
            bytes.extend(epoch.to_be_bytes());
            bytes.extend(home_epoch.to_be_bytes());
        }
        if ordinal != 0 { bytes.extend(ordinal.to_be_bytes()); }
        if let Some(commitment) = self.commitment {
            let (kind, digest) = match commitment {
                PlacedCommitment::Restore(digest) => (RESTORE, digest),
                PlacedCommitment::Control(ControlCommitment { kind, digest }) =>
                    (match kind { ControlKind::Mark => MARK, ControlKind::Xact => XACT }, digest),
            };
            bytes.push(kind);
            bytes.extend(digest);
        }
        Ok(bytes)
    }
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (value, rest) = bytes.split_first_chunk::<N>().ok_or_else(malformed)?;
    *bytes = rest;
    Ok(*value)
}

fn malformed() -> Anomaly {
    Anomaly::from_code(rtdb_history::errors::FRAME_HEADER, "Invalid placed frame header")
}
