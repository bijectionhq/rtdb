//! The stored form of one pack: whole committed packets in log order, behind an index of where each one stands.
//!
//! A frame proves nothing without its packet, because the log binds the complete payloads of an append. A pack holds what
//! the log held, so a record in it is as erasable as it was there: its body is ciphertext under the key of the record.

use std::ops::Range;

use bytes::Bytes;
use rtdb_log::CommittedPacket;
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::error::Result;

use super::{PackRange, malformed, step};

const NAME: &[u8; 12] = b"RTDB-PACKETS";
const FORMAT: u8 = 1;
/// The name, the format, both ends and the packet count.
pub(super) const HEADER_BYTES: usize = NAME.len() + 1 + 8 + 8 + 4;
/// The first position of a packet and the end of its bytes, counted from the first packet.
const SLOT_BYTES: usize = 8 + 8;
const _: () = assert!(HEADER_BYTES == 33 && SLOT_BYTES == 16);

pub(super) struct Header {
    count: u32,
    length: u64,
}

pub(super) struct Slot {
    pub(super) first: Lsn,
    /// Within the object.
    pub(super) bytes: Range<u64>,
}

pub(super) fn encode(packets: &[CommittedPacket]) -> Result<(PackRange, Bytes)> {
    let (Some(first), Some(last)) = (packets.first(), packets.last()) else { return Err(malformed()); };
    let range = PackRange { first: first.first(), last: last.last() };
    let count = u32::try_from(packets.len()).map_err(|_| malformed())?;
    let mut head = Vec::from(*NAME);
    head.push(FORMAT);
    head.extend(range.first.0.to_be_bytes());
    head.extend(range.last.0.to_be_bytes());
    head.extend(count.to_be_bytes());
    let mut body = Vec::new();
    let mut next = Some(range.first);
    for packet in packets {
        if !step::pack_member(next.map(|at| at.0), packet.first().0, packet.database() == first.database()) { return Err(malformed()); }
        next = packet.last().next();
        body.extend_from_slice(&packet.encode().map_err(|_| malformed())?);
        head.extend(packet.first().0.to_be_bytes());
        head.extend((body.len() as u64).to_be_bytes());
    }
    head.extend(body);
    Ok((range, head.into()))
}

impl Header {
    /// `length` is that of the whole object, whose name says `range`.
    pub(super) fn decode(bytes: &[u8], length: u64, range: PackRange) -> Result<Self> {
        let rest = bytes.strip_prefix(NAME).and_then(|rest| rest.strip_prefix(&[FORMAT])).ok_or_else(malformed)?;
        let (first, rest) = rest.split_first_chunk::<8>().ok_or_else(malformed)?;
        let (last, rest) = rest.split_first_chunk::<8>().ok_or_else(malformed)?;
        let count = u32::from_be_bytes(rest.try_into().map_err(|_| malformed())?);
        let named = PackRange { first: Lsn(u64::from_be_bytes(*first)), last: Lsn(u64::from_be_bytes(*last)) };
        if !step::valid_header(named == range, range.first.0, range.last.0, count, length) { return Err(malformed()); }
        Ok(Self { count, length })
    }

    pub(super) fn index(&self) -> Range<u64> {
        HEADER_BYTES as u64..step::index_end(self.count)
    }

    /// Where the packets of `range` stand. They follow each other without a gap, up to the end of the object.
    pub(super) fn slots(&self, index: &[u8], range: PackRange) -> Result<Vec<Slot>> {
        let start = self.index().end;
        let (slots, rest) = index.as_chunks::<SLOT_BYTES>();
        if !step::whole_index(slots.len(), rest.len(), self.count) { return Err(malformed()); }
        let mut placed: Vec<Slot> = Vec::with_capacity(slots.len());
        for slot in slots {
            placed.push(Slot::place(slot, start, range, placed.last())?);
        }
        if !step::ends_at(placed.last().map(|last| last.bytes.end), self.length) { return Err(malformed()); }
        Ok(placed)
    }
}

impl Slot {
    fn place(slot: &[u8; SLOT_BYTES], start: u64, range: PackRange, last: Option<&Slot>) -> Result<Self> {
        let (first, end) = slot.split_first_chunk::<8>().ok_or_else(malformed)?;
        let first = Lsn(u64::from_be_bytes(*first));
        let offset = u64::from_be_bytes(end.try_into().map_err(|_| malformed())?);
        let previous = last.map(|last| last.first.0);
        let from = last.map_or(start, |last| last.bytes.end);
        let end = step::slot_end(start, offset, from).ok_or_else(malformed)?;
        if !step::slot_position(previous, range.first.0, range.last.0, first.0) { return Err(malformed()); }
        Ok(Self { first, bytes: from..end })
    }

    fn decode_packet(&self, bytes: &Bytes) -> Result<CommittedPacket> {
        let (start, end) = (usize::try_from(self.bytes.start).map_err(|_| malformed())?, usize::try_from(self.bytes.end).map_err(|_| malformed())?);
        if !step::packet_fits(end, bytes.len()) { return Err(malformed()); }
        CommittedPacket::decode(bytes.slice(start..end)).map_err(|_| malformed())
    }
}

/// Every packet of a pack that is held whole.
pub(super) fn decode(bytes: &Bytes, range: PackRange) -> Result<Vec<CommittedPacket>> {
    let header = Header::decode(bytes.get(..HEADER_BYTES).ok_or_else(malformed)?, bytes.len() as u64, range)?;
    let index = header.index();
    let index = bytes.get(HEADER_BYTES..usize::try_from(index.end).map_err(|_| malformed())?).ok_or_else(malformed)?;
    let slots = header.slots(index, range)?;
    let mut next = Some(range.first);
    let mut packets = Vec::with_capacity(slots.len());
    for slot in slots {
        let packet = slot.decode_packet(bytes)?;
        if !step::indexed_packet(next.map(|at| at.0), slot.first.0, packet.first().0) { return Err(malformed()); }
        next = packet.last().next();
        packets.push(packet);
    }
    if !step::ends_at(packets.last().map(|packet| packet.last().0), range.last.0) { return Err(malformed()); }
    Ok(packets)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_log::{CommitProof, Frame, ProofKind};
    use rtdb_storage_encoding::coord::{Cut, WriterEpoch};

    fn packet(first: u64, count: u64) -> CommittedPacket {
        let frame = |at| Frame { cut: Cut::new([2; 16], at), epoch: WriterEpoch(1), body: Bytes::from(vec![7; at as usize]) };
        let proof = CommitProof { kind: ProofKind::Append, bytes: Bytes::from_static(b"proof") };
        CommittedPacket::new(Lsn(first), (first..first + count).map(frame).collect(), proof).unwrap()
    }

    #[test]
    fn a_pack_reads_back_whole_and_refuses_every_cut_of_itself() {
        let packets = vec![packet(3, 2), packet(5, 1), packet(6, 3)];
        let (range, bytes) = encode(&packets).unwrap();
        assert_eq!(range, PackRange { first: Lsn(3), last: Lsn(8) });
        assert_eq!(decode(&bytes, range).unwrap(), packets);
        for end in 0..bytes.len() { assert!(decode(&bytes.slice(..end), range).is_err(), "{end}"); }
        assert!(decode(&bytes, PackRange { last: Lsn(9), ..range }).is_err(), "the name and the header agree");
    }

    #[test]
    fn packets_with_a_gap_or_an_overlap_make_no_pack() {
        assert!(encode(&[]).is_err());
        assert!(encode(&[packet(3, 2), packet(6, 1)]).is_err());
        assert!(encode(&[packet(3, 2), packet(4, 1)]).is_err());
    }
}
