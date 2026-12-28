import RTDB.Link.Generated
import RTDB.Read.PageLaws

/-! The statements the Verus laws prove for a served page (`verification/verus/primary_walk/page_statement.rs`) are the
ones `RTDB.Read.PageLaws` derives `Served` from. `served_by_the_laws` is that derivation over the generated statements,
so each field of `Served` rests on a statement that a Verus law concludes. -/

namespace RTDB.Link.served_page

open RTDB.Read.VisibleWindow RTDB.Read.ServedPage RTDB.Read

theorem link_admits_ordered_access (allowed lifetime declared : Bool) :
    admits_ordered_access allowed lifetime declared ↔ PageLaws.orderedAccess allowed lifetime declared := by
  rfl

#print axioms link_admits_ordered_access
#print axioms PageLaws.hidden_has_no_ordered_access

theorem link_may_cost_spec (exhausted : Bool) (ranges : Nat) :
    may_cost_spec exhausted ranges ↔ PageLaws.mayCost exhausted ranges := by
  cases exhausted <;> simp [may_cost_spec, PageLaws.mayCost]

#print axioms link_may_cost_spec
#print axioms PageLaws.costing_stops

theorem link_uses_expiry_floor (expires series : Bool) :
    uses_expiry_floor expires series ↔ PageLaws.usesExpiryFloor expires series := by
  rfl

#print axioms link_uses_expiry_floor
#print axioms PageLaws.ordinary_page_keeps_cut

theorem link_show_costs (allowed partitioned expires : Bool) :
    show_costs allowed partitioned expires ↔ PageLaws.showCosts allowed partitioned expires := by
  cases allowed <;> cases partitioned <;> cases expires <;> simp [show_costs, PageLaws.showCosts]

#print axioms link_show_costs
#print axioms PageLaws.hidden_costs_withheld

theorem link_scan_costs (table database : Bool) :
    scan_costs table database ↔ PageLaws.scanCosts table database := by
  cases table <;> cases database <;> simp [scan_costs, PageLaws.scanCosts]

#print axioms link_scan_costs
#print axioms PageLaws.scoped_scan_withholds_costs

theorem link_reuse_receipt (displaced recorded : Bool) :
    reuse_receipt displaced recorded ↔ PageLaws.reuseReceipt displaced recorded := by
  cases displaced <;> cases recorded <;> simp [reuse_receipt, PageLaws.reuseReceipt]

#print axioms link_reuse_receipt
#print axioms PageLaws.displaced_seek_loses_receipt

theorem link_expand_batch (joins fusion : Bool) :
    expand_batch joins fusion ↔ PageLaws.expandBatch joins fusion := by
  cases joins <;> simp [expand_batch, PageLaws.expandBatch]

#print axioms link_expand_batch
#print axioms PageLaws.dependent_batch_not_expanded

theorem link_drain_region (behind : Bool) (queued : Nat) :
    drain_region behind queued ↔ PageLaws.drainRegion behind queued := by
  rfl

theorem link_region_cell (sought : Option Nat) (posted : Nat) :
    region_cell sought posted ↔ PageLaws.regionCell sought posted := by
  rfl

#print axioms link_drain_region
#print axioms link_region_cell
#print axioms PageLaws.region_cell_unique

theorem link_admits_spatial_row (allowed valid : Bool) :
    admits_spatial_row allowed valid ↔ PageLaws.spatialCandidate allowed valid := by
  rfl

#print axioms link_admits_spatial_row
#print axioms PageLaws.denied_spatial_candidate

theorem link_posting_belongs (samePlace inside : Bool) :
    posting_belongs samePlace inside ↔ PageLaws.expiryPosting samePlace inside := by
  rfl

theorem link_visible (current selected beyond : Bool) :
    visible current selected beyond ↔ PageLaws.expiryVisible current selected beyond := by
  simp [visible, PageLaws.expiryVisible, and_assoc]

#print axioms link_posting_belongs
#print axioms link_visible
#print axioms PageLaws.expiry_hit_requires_live_posting

theorem link_admits_point_key_query (placed closed rows : Bool) :
    admits_point_key_query placed closed rows ↔ PageLaws.pointEligible placed closed rows := by
  simp [admits_point_key_query, PageLaws.pointEligible, and_assoc]

theorem link_restricts_primary (points : Bool) (narrowed : Option Bool) :
    restricts_primary points narrowed ↔ PageLaws.restrictedPrimary points narrowed := by
  simp [restricts_primary, PageLaws.restrictedPrimary]

#print axioms link_admits_point_key_query
#print axioms link_restricts_primary
#print axioms PageLaws.points_required

def modeOf : VectorMode → PageLaws.VectorRequest
  | .Exact => .exactSearch
  | .Approximate bits => .approximate bits

theorem link_vector_mode_spec (asked : Option VectorMode) (served : VectorMode) :
    vector_mode_spec asked served ↔ PageLaws.vectorMode (asked.map modeOf) (modeOf served) := by
  cases asked with
  | none => cases served <;> simp [vector_mode_spec, PageLaws.vectorMode, modeOf]
  | some wanted =>
      cases wanted <;> cases served <;> simp [vector_mode_spec, PageLaws.vectorMode, modeOf]

#print axioms link_vector_mode_spec
#print axioms PageLaws.vector_recall_preserved
#print axioms PageLaws.full_recall_keeps_mode

theorem link_admits_vector_exactness (full precise approximate maximum outside : Bool) :
    admits_vector_exactness full precise approximate maximum outside ↔
      PageLaws.vectorExactness full precise approximate maximum outside := by
  cases full <;> cases precise <;> cases approximate <;> simp [admits_vector_exactness, PageLaws.vectorExactness]

theorem link_admits_vector_counts (examined beyond : Nat) (ceiling : Bool) :
    admits_vector_counts examined beyond ceiling ↔ PageLaws.vectorCounts examined beyond ceiling := by
  rfl

#print axioms link_admits_vector_exactness
#print axioms link_admits_vector_counts
#print axioms PageLaws.full_recall_without_ceiling

theorem link_distance_hit (fresh repeated ordered : Bool) :
    distance_hit fresh repeated ordered ↔ PageLaws.distanceHit fresh repeated ordered := by
  cases repeated <;> simp [distance_hit, PageLaws.distanceHit, and_assoc]

#print axioms link_distance_hit
#print axioms PageLaws.a_distance_tie_cannot_repeat

theorem link_projected_end_spec (region : Bool) (resume : Option (Option Bool)) :
    projected_end_spec region resume ↔ PageLaws.projectedEnd region resume := by
  simp [projected_end_spec, PageLaws.projectedEnd, or_assoc]

#print axioms link_projected_end_spec
#print axioms PageLaws.a_hidden_cut_requires_region

theorem link_ranked_identity (valid region zero table fused : Bool) (id place cap : Nat) :
    ranked_identity valid region zero table fused id place cap ↔
      PageLaws.rankedIdentity valid region zero table fused id place cap := by
  cases region <;> simp [ranked_identity, PageLaws.rankedIdentity, and_assoc]

theorem link_ranked_position (valid region : Bool) (cell : Nat) :
    ranked_position valid region cell ↔ PageLaws.rankedPosition valid region cell := by
  rfl

theorem link_ranked_successor (valid cut generation later : Bool) :
    ranked_successor valid cut generation later ↔ PageLaws.rankedSuccessor valid cut generation later := by
  simp [ranked_successor, PageLaws.rankedSuccessor, and_assoc]

#print axioms link_ranked_identity
#print axioms link_ranked_position
#print axioms link_ranked_successor
#print axioms PageLaws.ranked_cell_has_zero_score
#print axioms PageLaws.ranked_cursor_progress

theorem link_ordered_width_spec (width columns : Nat) (selected : Bool) :
    ordered_width_spec width columns selected ↔ PageLaws.orderedWidth width columns selected := by
  simp [ordered_width_spec, PageLaws.orderedWidth]
  omega

theorem link_unit_room (count limit : Nat) (repeated : Bool) :
    unit_room count limit repeated ↔ PageLaws.unitRoom count limit repeated := by
  cases repeated <;> simp [unit_room, PageLaws.unitRoom] <;> omega

#print axioms link_ordered_width_spec
#print axioms link_unit_room
#print axioms PageLaws.an_ordered_key_has_an_id
#print axioms PageLaws.a_full_page_only_extends_its_last_key

theorem link_ordered_end_spec (selected precise : Bool) (advanced covered : Option Bool) :
    ordered_end_spec selected precise advanced covered ↔ PageLaws.orderedEnd selected precise advanced covered := by
  cases selected <;> cases precise <;>
    simp [ordered_end_spec, PageLaws.orderedEnd, PageLaws.rowBoundary]

#print axioms link_ordered_end_spec
#print axioms PageLaws.ordered_end_keeps_precision

theorem link_same_precision (lower upper : Option Bool) :
    same_precision lower upper ↔ PageLaws.samePrecision lower upper := by
  simp [same_precision, PageLaws.samePrecision, or_assoc]

theorem link_unit_end_spec (identities limit : Nat) (resume : Option (Option Bool)) :
    unit_end_spec identities limit resume ↔ PageLaws.unitEnd identities limit resume := by
  rfl

theorem unit_cursor_cannot_skip {identities limit : Nat} (last : Option Bool)
    (page : unit_end_spec identities limit (some last)) : last = some true :=
  (PageLaws.unit_resume_has_last ((link_unit_end_spec _ _ _).mp page)).2

#print axioms link_same_precision
#print axioms link_unit_end_spec
#print axioms PageLaws.precision_preserved
#print axioms unit_cursor_cannot_skip

theorem link_straddles (prior now next : Int) :
    straddles prior now next ↔ PageLaws.straddles prior now next := by
  rfl

theorem link_advance (ordered sameKey withinKey : Bool) :
    advance ordered sameKey withinKey ↔ PageLaws.seriesAdvance ordered sameKey withinKey := by
  cases sameKey <;> simp [advance, PageLaws.seriesAdvance]

theorem link_resume_at_last (count limit : Nat) (same : Bool) :
    resume_at_last count limit same ↔ PageLaws.seriesResume count limit same := by
  simp [resume_at_last, PageLaws.seriesResume, and_comm]

theorem one_present_pair {first middle now : Int} (pair : straddles first now middle) (last : Int) :
    ¬ straddles middle now last := by
  rw [link_straddles]
  exact PageLaws.no_third_present ((link_straddles _ _ _).mp pair) last

#print axioms link_straddles
#print axioms link_advance
#print axioms link_resume_at_last
#print axioms one_present_pair
#print axioms PageLaws.resume_requires_full_page

theorem link_row_boundary_spec (valid : Bool) (advanced covered : Option Bool) :
    row_boundary_spec valid advanced covered ↔
      PageLaws.rowBoundary valid advanced covered := by
  cases valid <;> simp [row_boundary_spec, PageLaws.rowBoundary]

theorem link_reports_only (selected reported : List UInt8 → Bool) :
    reports_only selected reported ↔ PageLaws.ReportsOnly selected reported :=
  ⟨fun all key found => all key found, fun all key found => all key found⟩

theorem link_reports_every (selected stored reported : List UInt8 → Bool) :
    reports_every selected stored reported ↔ PageLaws.ReportsEvery selected stored reported :=
  ⟨fun all key inside found => all key ⟨inside, found⟩, fun all key both => all key both.1 both.2⟩

theorem link_stores_every (written : List UInt8 → Nat → Bool) (stored : List UInt8 → Bool) (cut : Nat) :
    stores_every written stored cut ↔ PageLaws.StoresEvery written stored cut :=
  ⟨fun all key position wrote low => all key position ⟨wrote, low⟩, fun all key position both => all key position both.1 both.2⟩

theorem link_defined_by (version : Int × Int × Bool × Nat) (time : Int) :
    defined_by version time ↔ PageLaws.Defines version time := by
  simp [defined_by, PageLaws.Defines]

private theorem indexed (versions : List (Int × Int × Bool × Nat)) (index : Int) (nonnegative : 0 ≤ index)
    (present : index.toNat < versions.length) : versions[index.toNat]? = some (seqIndex versions index) := by
  rw [seqIndex, ite_eq_left nonnegative, List.getElem?_eq_getElem present]
  rfl

theorem link_newest (versions : List (Int × Int × Bool × Nat)) (cut : Nat) (index time : Int) :
    newest versions cut index time ↔ 0 ≤ index ∧ PageLaws.Newest versions cut index.toNat time := by
  constructor
  · rintro ⟨⟨nonnegative, inside⟩, admitted, defined, first⟩
    have present : index.toNat < versions.length := by omega
    refine ⟨nonnegative, ⟨_, indexed versions index nonnegative present, admitted, (link_defined_by _ _).mp defined⟩,
      fun j before v found low defines => ?_⟩
    have place : j < versions.length := by omega
    have held := indexed versions (j : Int) (by omega) (by simpa using place)
    rw [Int.toNat_natCast] at held
    have same : v = seqIndex versions (j : Int) := Option.some.inj (found.symm.trans held)
    rw [same] at low defines
    exact first (j : Int) ⟨⟨by omega, by omega⟩, low⟩ ((link_defined_by _ _).mpr defines)
  · rintro ⟨nonnegative, ⟨v, found, admitted, defined⟩, first⟩
    obtain ⟨present, _⟩ := List.getElem?_eq_some_iff.mp found
    have same : v = seqIndex versions index :=
      Option.some.inj (found.symm.trans (indexed versions index nonnegative present))
    rw [same] at admitted defined
    refine ⟨⟨nonnegative, by omega⟩, admitted, (link_defined_by _ _).mpr defined, ?_⟩
    rintro newer ⟨⟨positive, before⟩, low⟩ defines
    have place : newer.toNat < versions.length := by omega
    exact first newer.toNat (by omega) _ (indexed versions newer positive place) low ((link_defined_by _ _).mp defines)

theorem link_keeps_newest (versions : List (Int × Int × Bool × Nat)) (cut : Nat) (kept : Int → Bool) (start stop : Int) :
    keeps_newest versions cut kept start stop ↔
      PageLaws.KeepsNewest versions cut (fun i => kept (i : Int)) start stop := by
  constructor
  · intro all i time after before found
    exact all (i : Int) time ⟨⟨after, before⟩, (link_newest versions cut i time).mpr ⟨by omega, by simpa using found⟩⟩
  · rintro all index time ⟨⟨after, before⟩, found⟩
    obtain ⟨nonnegative, shown⟩ := (link_newest versions cut index time).mp found
    have held : kept (index.toNat : Int) = true := all index.toNat time after before shown
    rwa [Int.toNat_of_nonneg nonnegative] at held

/-- Each field of `Served` from the statements the Verus laws conclude. `Seen` says how the running program fits them. -/
theorem served_by_the_laws {V : Type} {log held : List UInt8 → List (Version V)}
    {selected stored reported : List UInt8 → Bool} {written : List UInt8 → Nat → Bool} {kept : List UInt8 → Int → Bool}
    {start stop : Int} {page : Page (List UInt8) V}
    (seen : PageLaws.Seen log held reported written (fun k i => kept k (i : Int)) (fun t => start ≤ t ∧ t < stop) page)
    (only : reports_only selected reported)
    (every : reports_every selected stored reported)
    (stores : stores_every written stored page.cut)
    (newest : ∀ k, k ∈ page.keys → keeps_newest ((held k).map PageLaws.spanOf) page.cut (kept k) start stop) :
    Served log (fun k => selected k = true) (fun t => start ≤ t ∧ t < stop) page :=
  PageLaws.served_by seen ((link_reports_only _ _).mp only) ((link_reports_every _ _ _).mp every)
    ((link_stores_every _ _ _).mp stores) fun k member => (link_keeps_newest _ _ _ _ _).mp (newest k member)

#print axioms link_reports_only
#print axioms link_reports_every
#print axioms link_stores_every
#print axioms link_defined_by
#print axioms link_newest
#print axioms link_keeps_newest
#print axioms served_by_the_laws

end RTDB.Link.served_page
