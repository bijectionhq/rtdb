import RTDB.Link.Generated
import RTDB.Query.Aggregates
import RTDB.Query.OuterJoin
import RTDB.Query.Semantics

namespace RTDB.Link.row_need

/-- `row_need::beneath_selection` is `Needed.beneathSelection`. -/
theorem link_beneath_selection (needed : RTDB.Query.OuterJoin.Needed) :
    RTDB.Link.row_need.beneath_selection needed = RTDB.Query.OuterJoin.Needed.beneathSelection needed := by
  cases needed <;> rfl

/-- `row_need::drops_order` is `Needed.dropsOrder`. -/
theorem link_drops_order (needed : RTDB.Query.OuterJoin.Needed) :
    drops_order needed ↔ RTDB.Query.OuterJoin.Needed.dropsOrder needed = true := by
  cases needed <;> simp [RTDB.Link.row_need.drops_order, RTDB.Query.OuterJoin.Needed.dropsOrder]

/-- `row_need::drops_limit` is `Needed.dropsLimit`. -/
theorem link_drops_limit (needed : RTDB.Query.OuterJoin.Needed) (skips takes : Bool) :
    drops_limit needed skips takes ↔ RTDB.Query.OuterJoin.Needed.dropsLimit needed skips takes = true := by
  cases needed <;> cases skips <;> cases takes <;>
    simp [RTDB.Link.row_need.drops_limit, RTDB.Query.OuterJoin.Needed.dropsLimit]

/-- `row_need::bounds_fuse` is `boundsFuse`. -/
theorem link_bounds_fuse (outer inner counted : Bool) :
    bounds_fuse outer inner counted ↔ RTDB.Query.Semantics.boundsFuse outer inner counted = true := by
  cases outer <;> cases inner <;> cases counted <;>
    simp [RTDB.Link.row_need.bounds_fuse, RTDB.Query.Semantics.boundsFuse]

/-- `row_need::presence_serves` is `presenceServes`. -/
theorem link_presence_serves (counted valued : Bool) :
    presence_serves counted valued ↔ RTDB.Query.Aggregates.presenceServes counted valued = true := by
  cases counted <;> cases valued <;>
    simp [RTDB.Link.row_need.presence_serves, RTDB.Query.Aggregates.presenceServes]

theorem link_counts_presence (c d : Bool) :
    counts_presence c d ↔ RTDB.Query.Aggregates.countsPresence c d = true := by
  cases c <;> cases d <;> simp [counts_presence, RTDB.Query.Aggregates.countsPresence]

theorem link_presence_source {T : Type} [Nonempty T] (requested : Bool) (direct : Option T) :
    presence_source requested direct = RTDB.Query.Aggregates.presenceSource requested direct := by
  cases requested <;> rfl

theorem link_count_source {T : Type} [Nonempty T] (c d : Bool) (direct : Option T) :
    count_source c d direct = RTDB.Query.Aggregates.countSource c d direct := by
  cases c <;> cases d <;> rfl

theorem link_stored_payload (d i m : Bool) :
    stored_payload d i m ↔ RTDB.Query.Aggregates.storedPayload d i m = true := by
  cases d <;> cases i <;> cases m <;> simp [stored_payload, RTDB.Query.Aggregates.storedPayload]

theorem link_scan_presence (r p d i m : Bool) :
    scan_presence r p d i m ↔ RTDB.Query.Aggregates.scanPresence r p d i m = true := by
  cases r <;> cases p <;> cases d <;> cases i <;> cases m <;>
    simp [scan_presence, RTDB.Query.Aggregates.scanPresence, RTDB.Query.Aggregates.presenceServes,
      RTDB.Query.Aggregates.storedPayload]

#print axioms link_scan_presence
#print axioms link_counts_presence
#print axioms link_presence_source
#print axioms link_count_source
#print axioms link_stored_payload
#print axioms link_presence_serves
#print axioms link_beneath_selection
#print axioms link_drops_order
#print axioms link_drops_limit
#print axioms link_bounds_fuse

end RTDB.Link.row_need
