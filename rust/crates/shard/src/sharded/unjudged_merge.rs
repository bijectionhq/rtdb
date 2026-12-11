//! The durable state a merge left before the merge guard (R60 P1), for the tests that pin how a database holding it reopens:
//! a merge that appended its `Place` and its `Adopted` without judging first whether home's catalog re-admits the giver's
//! files, then met the refusal. No production path builds it any more (`require_readmittable` in `own_log`).

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::error::Result;

use super::{Sharded, invalid, own_tail};
use crate::{copied_within, give_back};

impl Sharded {
    /// Merges `shard` into home as a merge did before the guard: home appends the `Place`, applies the giver's tail and
    /// appends the `Adopted` naming the giver's listed root, and only then re-admits the giver's files. Answers the
    /// re-admission's outcome; the giver's writer and database stay as the refused merge left them, never disposed of.
    pub(crate) async fn fixture_merge_unjudged(&mut self, shard: ShardId) -> Result<()> {
        self.rest().await?;
        let mut giver = self.writers.remove(&shard).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let root = self.roots.get(&shard).map(|root| root.root.digest);
        let port = self.own_ports.get(&shard).cloned().ok_or_else(|| invalid("No database of its own holds the shard's stream"))?;
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let handoff = give_back(&self.home, &mut giver, home_writer).await?;
        let frames = own_tail(port.log().as_ref(), shard, giver.head().catalog().frontier(), handoff.place).await?;
        let tail = copied_within(&frames, u64::MAX)?;
        home_writer.note_census_before(handoff.place);
        home_writer.apply_tail(&frames, Vec::new(), handoff.place, &handoff.places).await?;
        let at = home_writer.append_adopted(handoff.place, shard, root, tail).await?.map_or(handoff.place, |bound| bound.through);
        let readmitted = home_writer.readmit_merged(handoff.place, at, giver.head()).await;
        self.writers.insert(shard, giver);
        readmitted
    }
}
