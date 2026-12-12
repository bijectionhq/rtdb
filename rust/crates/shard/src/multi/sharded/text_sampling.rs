//! Orders exact text corpus samples at the owner of the anchor place.

use super::*;

impl Sharded {
    /// One tick of the anchors' sampling (SHARD-v2 R57 §3.1), over writers at rest: each shard that owns the anchor cell of a
    /// place it holds a published history of pins the owners of the place complete at its own applied version, sums their exact
    /// partials there, and, if the sum drifted from the history's live counts or an owner's signed correction is owed, appends
    /// the sample as a record of its own stream ([`ShardWriter::publish_text_record`]). A place whose owners are not all complete
    /// at the cut yet is left to the next tick, never sampled from a partial sum. A database none of whose places is shared
    /// holds no history and appends nothing: at N = 1 this is inert. Returns the number of samples appended.
    pub async fn sample_text(&mut self) -> Result<usize> {
        self.rest().await?;
        if self.writers.values().all(|writer| {
            writer.head().meta.text_history_places().is_empty() && writer.head().meta.text_partial_places().is_empty()
        }) {
            return Ok(0);
        }
        // A place born split holds no set and no history until its anchor's first sample, and its anchor may own none of its rows:
        // the owners' partials name it, and the shard that owns its anchor cell starts its history (SHARD-v2 R57 §3.1).
        let mut born: BTreeMap<ShardId, BTreeMap<(rtdb_index::section::SectionKey, Vec<u8>), rtdb_value::id::Place>> = BTreeMap::new();
        for writer in self.writers.values() {
            for (key, name, place, anchor) in writer.shared_text_places()? {
                if self.writers.get(&anchor).is_some_and(|anchored| anchored.head().meta.text_epochs(&key, &name).is_none()) {
                    born.entry(anchor).or_default().insert((key, name), place);
                }
            }
        }
        let reads = self.reads();
        let mut sampled = 0;
        for (shard, writer) in self.writers.iter_mut() {
            let mut places = writer.anchored_text_places()?;
            places.extend(born.remove(shard).into_iter().flatten().map(|((key, name), place)| (key, name, place)));
            for (key, name, place) in places {
                let at = writer.applied_through();
                if writer.head().meta.text_epochs(&key, &name).is_some_and(|history| history.through() >= at) {
                    continue;
                }
                let cut = match reads.pin_cut_for(&BTreeSet::from([place]), at).await {
                    Ok(cut) => cut,
                    Err(error) if error.code.name == rtdb_writer::errors::INCOMPLETE.name => continue,
                    Err(error) => return Err(error),
                };
                let Some(time) = self.home.cut_time(at) else { continue };
                let sample = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new(writer.head().cut().basis.database_id(), at.0), system_time: time };
                let record = match crate::anchor_sample(&reads.placement, *shard, &cut, sample, &writer.head().meta, &key, &name, place) {
                    Ok(record) => record,
                    Err(error) if error.code.name == rtdb_writer::errors::INCOMPLETE.name => continue,
                    Err(error) => return Err(error),
                };
                if crate::sample_due(&writer.head().meta, &record) {
                    writer.publish_text_record(&record).await?;
                    sampled += 1;
                }
            }
        }
        Ok(sampled)
    }
}
