use super::*;

impl BoundHeads {
    /// The serving pool's limits and headroom (round 28 converged item 3), from memory. A capability reads it only in
    /// its own cell.
    pub async fn pool_envelope(&self) -> Reply<proto::PoolEnvelope> {
        self.heads.reaches_cell(CellRead::Envelope, self.principal.role_session(), false)?;
        let envelope = self.heads.access.pool_envelope().ok_or(Reason::Unavailable(Empty {}))?;
        let (limits, headroom, writer_capacity) = (envelope.limits, envelope.headroom, envelope.writer_capacity);
        Ok(proto::PoolEnvelope {
            pool: envelope.pool.to_string(),
            limits: Some(proto::PoolLimits {
                max_nodes: limits.max_nodes.map(std::num::NonZeroU32::get),
                max_open_per_node: limits.max_open_per_node,
                quota_bytes: limits.quota_bytes,
                max_record_bytes: limits.max_record_bytes,
                writer_appends_per_second: writer_capacity.map(|capacity| capacity.appends_per_second),
                writer_submits_per_batch: writer_capacity.and_then(|capacity| capacity.submits_per_batch_milli),
                writer_submits_per_second: writer_capacity.and_then(|capacity| capacity.submits_per_second()),
            }),
            headroom: Some(proto::PoolHeadroom {
                summary_version: headroom.summary_version,
                updated_at_millis: headroom.updated_at_millis,
                refresh_by_millis: headroom.refresh_by_millis,
                live_nodes: headroom.live_nodes,
                draining_nodes: headroom.draining_nodes,
                free_node_capacity: headroom.free_node_capacity,
            }),
        })
    }
}
