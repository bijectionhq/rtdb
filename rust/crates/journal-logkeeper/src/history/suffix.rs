use journal_history::{merkle::{Frontier, inclusion_ranges}, Archive, Cut, Leaf};
use serde::{Deserialize, Serialize};

use super::{AuthenticatedCut, Epoch, HistoryArchive, HistoryInclusion, InvalidProof, JournalTrustAnchor, Lsn};

/// Authenticates a contiguous suffix with one frontier and a fixed signed cut.
pub struct HistorySuffixVerifier {
    cut: AuthenticatedCut,
    frontier: Frontier,
}

impl HistorySuffixVerifier {
    pub fn new(first: HistoryInclusion, anchor: &JournalTrustAnchor) -> Result<Self, InvalidProof> {
        let leaf = first.verify(anchor)?;
        let cut = AuthenticatedCut(first.0.cut);
        // Left siblings on the inclusion path are the maximal subtrees before the first record.
        let peaks = inclusion_ranges(leaf.at, cut.end().0).map_err(|_| InvalidProof)?
            .into_iter().zip(&first.0.path).rev()
            .filter_map(|(range, root)| (range.end < leaf.at.0).then_some(*root))
            .collect::<Vec<_>>();
        let frontier = Frontier::from_peaks(leaf.at.0 - 1, &peaks).ok_or(InvalidProof)?;
        Ok(Self { cut, frontier })
    }

    pub fn cut(&self) -> &AuthenticatedCut { &self.cut }

    pub fn push(&mut self, at: Lsn, epoch: Epoch, payload_sha256: [u8; 32]) -> Result<(), InvalidProof> {
        if self.frontier.size().checked_add(1) != Some(at.0) || at > self.cut.end() {
            return Err(InvalidProof);
        }
        let leaf = Leaf { stream: self.cut.stream(), at, writer_epoch: epoch, payload_sha256, timing: None };
        if !leaf.valid() { return Err(InvalidProof); }
        self.frontier.push(leaf.hash());
        Ok(())
    }

    pub fn finish(self) -> Result<(), InvalidProof> {
        if self.frontier.size() != self.cut.end().0 || self.frontier.root() != self.cut.root() {
            return Err(InvalidProof);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryFrontier {
    end: Lsn,
    peaks: Vec<[u8; 32]>,
}

impl HistoryFrontier {
    pub fn end(&self) -> Lsn { self.end }

    pub fn root(&self) -> Result<[u8; 32], InvalidProof> {
        Ok(self.restore()?.root())
    }

    fn restore(&self) -> Result<Frontier, InvalidProof> {
        Frontier::from_peaks(self.end.0, &self.peaks).ok_or(InvalidProof)
    }
}

impl HistoryArchive {
    pub fn frontier(&self) -> Result<HistoryFrontier, InvalidProof> {
        let mut frontier = Frontier::default();
        for leaf in self.0.tree.leaves() {
            frontier.push(leaf.map_err(|_| InvalidProof)?.hash());
        }
        let end = self.end();
        if frontier.size() != end.0 || frontier.root() != self.cut().root() {
            return Err(InvalidProof);
        }
        Ok(HistoryFrontier { end, peaks: frontier.peaks().collect() })
    }

    pub fn extend_with(
        mut self, suffix: &HistorySuffix, anchor: &JournalTrustAnchor,
    ) -> Result<Self, InvalidProof> {
        self.verify(anchor)?;
        suffix.verify(anchor)?;
        let base = self.cut();
        if base.stream() != suffix.cut.stream() || base.journal() != suffix.cut.journal()
            || base.end() != suffix.prefix.end() || base.root() != suffix.prefix.root()?
        {
            return Err(InvalidProof);
        }
        self.0.tree.extend(suffix.leaves()).map_err(|_| InvalidProof)?;
        Ok(Self(Archive { cut: suffix.cut.0.clone(), tree: self.0.tree }))
    }
}

/// A certified extension of a prepared prefix. Its leaves are ordinary journal records.
pub struct HistorySuffix {
    cut: AuthenticatedCut,
    prefix: HistoryFrontier,
    records: Vec<(Epoch, [u8; 32])>,
}

impl HistorySuffix {
    pub fn new(cut: AuthenticatedCut, prefix: HistoryFrontier, records: Vec<(Epoch, [u8; 32])>) -> Self {
        Self { cut, prefix, records }
    }

    pub fn cut(&self) -> &AuthenticatedCut { &self.cut }

    pub fn prefix(&self) -> &HistoryFrontier { &self.prefix }

    pub fn certificate_bytes(&self) -> usize { self.cut.0.bytes().len() }

    pub fn verify(&self, anchor: &JournalTrustAnchor) -> Result<(), InvalidProof> {
        let chain = self.cut.0.verified(&anchor.0).map_err(|_| InvalidProof)?;
        if self.cut.end().0.checked_sub(self.prefix.end.0) != Some(self.records.len() as u64) {
            return Err(InvalidProof);
        }
        let mut frontier = self.prefix.restore()?;
        for leaf in self.leaves() {
            if !leaf.valid() || chain.epoch_of(leaf.at) != Some(leaf.writer_epoch) {
                return Err(InvalidProof);
            }
            frontier.push(leaf.hash());
        }
        if frontier.root() != self.cut.root() { return Err(InvalidProof); }
        Ok(())
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, InvalidProof> {
        let cut = self.cut.0.bytes();
        let size = u32::try_from(cut.len()).map_err(|_| InvalidProof)?;
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&self.prefix.end.0.to_be_bytes());
        for peak in &self.prefix.peaks { bytes.extend_from_slice(peak); }
        bytes.extend_from_slice(&size.to_be_bytes());
        bytes.extend_from_slice(&cut);
        for (epoch, digest) in &self.records {
            bytes.extend_from_slice(&epoch.0.to_be_bytes());
            bytes.extend_from_slice(digest);
        }
        Ok(bytes)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, InvalidProof> {
        let (end, rest) = bytes.split_first_chunk::<8>().ok_or(InvalidProof)?;
        let end = Lsn(u64::from_be_bytes(*end));
        let (peaks, rest) = rest.split_at_checked(end.0.count_ones() as usize * 32).ok_or(InvalidProof)?;
        let (peaks, _) = peaks.as_chunks::<32>();
        let (size, rest) = rest.split_first_chunk::<4>().ok_or(InvalidProof)?;
        let (cut, records) = rest.split_at_checked(u32::from_be_bytes(*size) as usize).ok_or(InvalidProof)?;
        let cut = AuthenticatedCut(Cut::decode(cut).map_err(|_| InvalidProof)?);
        let (records, remainder) = records.as_chunks::<40>();
        if !remainder.is_empty() || cut.end().0.checked_sub(end.0) != Some(records.len() as u64) {
            return Err(InvalidProof);
        }
        let records = records.iter().map(|record| {
            let (epoch, digest) = record.split_first_chunk::<8>().expect("a fixed-size record");
            (Epoch(u64::from_be_bytes(*epoch)), digest.try_into().expect("a SHA-256 digest"))
        }).collect();
        Ok(Self::new(cut, HistoryFrontier { end, peaks: peaks.to_vec() }, records))
    }

    fn leaves(&self) -> impl Iterator<Item = Leaf> + '_ {
        self.records.iter().enumerate().map(|(index, (epoch, digest))| Leaf {
            stream: self.cut.stream(),
            at: Lsn(self.prefix.end.0 + index as u64 + 1),
            writer_epoch: *epoch,
            payload_sha256: *digest,
            timing: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use sha2::{Digest, Sha256};

    use crate::{Journal, StreamJournal, testing::{Cluster, Options, genesis}};

    use super::*;

    #[tokio::test]
    async fn streaming_suffix_authenticates_every_record_under_the_same_cut() {
        const WRITER: &str = "urn:logkeeper:client:streaming-history";
        let cluster = Cluster::in_memory(Options::new([WRITER])).await.unwrap();
        let journal = StreamJournal::for_cluster(&cluster, WRITER).unwrap();
        let stream = journal.create(genesis(&cluster, 1)).await.unwrap();
        let epoch = Epoch(1);
        journal.seal(stream, epoch).await.unwrap();
        let records = (1..=69u8).map(|value| Bytes::from(vec![value])).collect::<Vec<_>>();
        let end = journal.append(stream, epoch, Lsn(1), records.clone()).await.unwrap();
        for first in [1, 6, 65, 69] {
            let proof = journal.inclusion(stream, Lsn(first), end).await.unwrap();
            let mut verified = HistorySuffixVerifier::new(proof, journal.anchor()).unwrap();
            for at in first..=end.0 {
                verified.push(Lsn(at), epoch, Sha256::digest(&records[(at - 1) as usize]).into()).unwrap();
            }
            verified.finish().unwrap();
        }

        let proof = journal.inclusion(stream, Lsn(6), end).await.unwrap();
        let mut incomplete = HistorySuffixVerifier::new(proof.clone(), journal.anchor()).unwrap();
        assert!(incomplete.push(Lsn(7), epoch, [0; 32]).is_err());
        assert!(incomplete.finish().is_err());

        let mut altered = HistorySuffixVerifier::new(proof, journal.anchor()).unwrap();
        for at in 6..=end.0 {
            let digest = if at == 34 { Sha256::digest(b"substitute") } else { Sha256::digest(&records[(at - 1) as usize]) };
            altered.push(Lsn(at), epoch, digest.into()).unwrap();
        }
        assert!(altered.finish().is_err());
    }

    #[tokio::test]
    async fn compact_history_suffix_authenticates_both_sides_of_the_seal() {
        const WRITER: &str = "urn:logkeeper:client:lineage-suffix";
        let cluster = Cluster::in_memory(Options::new([WRITER])).await.unwrap();
        let journal = StreamJournal::for_cluster(&cluster, WRITER).unwrap();
        let stream = journal.create(genesis(&cluster, 1)).await.unwrap();
        journal.seal(stream, Epoch(1)).await.unwrap();
        let base = [b"a", b"b", b"c"].map(|value| Bytes::from_static(value));
        journal.append(stream, Epoch(1), Lsn(1), base.to_vec()).await.unwrap();
        let prefix = journal.archive(stream, Lsn(3)).await.unwrap();
        journal.seal(stream, Epoch(2)).await.unwrap();
        let tail = [b"d", b"e"].map(|value| Bytes::from_static(value));
        journal.append(stream, Epoch(2), Lsn(4), tail.to_vec()).await.unwrap();
        let sealed = journal.close(stream).await.unwrap();
        let records = tail.iter().map(|value| (Epoch(2), Sha256::digest(value).into())).collect::<Vec<_>>();
        let frontier = prefix.frontier().unwrap();
        let suffix = HistorySuffix::new(sealed.clone(), frontier.clone(), records.clone());
        let serialized = suffix.to_bytes().unwrap();
        assert_eq!(serialized.len(), 12 + frontier.peaks.len() * 32 + suffix.certificate_bytes() + 40 * tail.len());
        let decoded = HistorySuffix::from_bytes(&serialized).unwrap();
        decoded.verify(journal.anchor()).unwrap();

        let mut wrong = records.clone();
        wrong[0].0 = Epoch(1);
        assert!(HistorySuffix::new(sealed.clone(), frontier.clone(), wrong).verify(journal.anchor()).is_err());
        let mut wrong = frontier;
        wrong.peaks[0][0] ^= 1;
        assert!(HistorySuffix::new(sealed.clone(), wrong, records).verify(journal.anchor()).is_err());
        assert!(HistorySuffix::from_bytes(&serialized[..serialized.len() - 1]).is_err());

        let anchor = journal.anchor().clone();
        drop(journal);
        drop(cluster);
        let history = prefix.extend_with(&decoded, &anchor).unwrap();
        history.verify(&anchor).unwrap();
        assert!(history.cut().same_prefix(&sealed));
        for (index, record) in base.iter().chain(&tail).enumerate() {
            let at = Lsn(index as u64 + 1);
            let inclusion = history.inclusion(at).unwrap();
            assert!(inclusion.cut().same_prefix(&sealed));
            assert_eq!(inclusion.verify(&anchor).unwrap().payload_sha256, <[u8; 32]>::from(Sha256::digest(record)));
        }
    }
}
