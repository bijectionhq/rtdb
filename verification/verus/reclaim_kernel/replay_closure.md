# Block-catalog replay proof

The block-catalog replay proof checked exact dependency enumeration and five omissions involving adopted tables, oversized payloads, tries, search runs, and artefacts.
The [proof, controls and representation correspondence](https://github.com/bijectionhq/rtdb/blob/4cf7f49c6c8c28afdeafc6c30a72e34f7761b9d0/verification/verus/reclaim_kernel/replay_closure.md) are preserved at the verified source revision recorded in [the landed gate](../../rtdb/evidence/W3-merged-reclaim-proof-landed.md).

The paged catalog replaces block and table-block persistence.
The [Reclaim recovery laws](../../rtdb/RTDB/Reclaim/Log.lean) protect the admitted replay suffix and every required dependency reachable from the pinned image through the producer's declared edges.
The dependency law takes completeness of those edges as a premise.
