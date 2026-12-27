import RTDB.Link.Generated
import RTDB.Recovery.MemoryCut

namespace RTDB.Link.memory_cut

open RTDB.Recovery.MemoryCut

theorem link_empty_edit (gone : Nat) (put : Nat) :
    empty_edit gone put ↔ emptyEdit gone put := by
  unfold empty_edit emptyEdit
  omega

theorem link_ordered_edit (removals : Bool) (writes : Bool) :
    ordered_edit removals writes ↔ orderedEdit removals writes := by
  rfl

theorem link_check_pairs (interests : Bool) (deadlines : Bool) :
    check_pairs interests deadlines ↔ checkPairs interests deadlines := by
  unfold check_pairs checkPairs
  grind

theorem link_stored_version (version : Nat) :
    stored_version version ↔ storedVersion version := by
  unfold stored_version storedVersion
  omega

theorem link_keep_versions (empty : Bool) (catalog : Nat) (erasure : Nat) (next_catalog : Nat) (next_erasure : Nat) :
    keep_versions empty catalog erasure next_catalog next_erasure ↔ keepVersions empty catalog erasure next_catalog next_erasure := by
  unfold keep_versions keepVersions
  grind

theorem link_keep_carries (counts : Bool) (settled : Bool) (grouped : Bool) (held : Nat) (reflected : Nat) :
    keep_carries counts settled grouped held reflected ↔ keepCarries counts settled grouped held reflected := by
  unfold keep_carries keepCarries
  grind

theorem link_sample_before (left : Int) (right : Int) :
    sample_before left right ↔ sampleBefore left right := by
  rfl

theorem link_recount_stats (redefined : Bool) (visibility_changed : Bool) :
    recount_stats redefined visibility_changed ↔ recountStats redefined visibility_changed := by
  unfold recount_stats recountStats
  grind

theorem link_omit_table (same : Bool) (recount : Bool) (rows_empty : Bool) (stats_kept : Bool) :
    omit_table same recount rows_empty stats_kept ↔ omitTable same recount rows_empty stats_kept := by
  unfold omit_table omitTable
  grind

theorem link_same_event (version_matches : Bool) (interval_matches : Bool) :
    same_event version_matches interval_matches ↔ sameEvent version_matches interval_matches := by
  rfl

theorem link_event_slot (index : Nat) (length : Nat) :
    event_slot index length ↔ eventSlot index length := by
  rfl

theorem link_rewrite_prefix (changed : Nat) (removed : Nat) :
    rewrite_prefix changed removed ↔ rewritePrefix changed removed := by
  unfold rewrite_prefix rewritePrefix
  omega

theorem link_sample_version (first : Nat) (other : Nat) :
    sample_version first other ↔ sampleVersion first other := by
  unfold sample_version sampleVersion
  omega

theorem link_series_delta (remaining : Nat) (uniform : Bool) :
    series_delta remaining uniform ↔ seriesDelta remaining uniform := by
  unfold series_delta seriesDelta
  grind

theorem link_table_header (unnamed : Bool) (known : Bool) :
    table_header unnamed known ↔ tableHeader unnamed known := by
  rfl

#print axioms link_empty_edit
#print axioms link_ordered_edit
#print axioms link_check_pairs
#print axioms link_stored_version
#print axioms link_keep_versions
#print axioms link_keep_carries
#print axioms link_sample_before
#print axioms link_recount_stats
#print axioms link_omit_table
#print axioms link_same_event
#print axioms link_event_slot
#print axioms link_rewrite_prefix
#print axioms link_sample_version
#print axioms link_series_delta
#print axioms link_table_header

end RTDB.Link.memory_cut
