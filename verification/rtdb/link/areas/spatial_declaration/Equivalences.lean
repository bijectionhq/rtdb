import RTDB.Link.Generated
import RTDB.Recovery.StoredRecords

namespace RTDB.Link.spatial_declaration

open RTDB.Recovery.StoredRecords

theorem link_partition_width (columns : Nat) :
    partition_width columns ↔ spatialWidth columns := by
  simp [partition_width, spatialWidth] <;> omega

theorem link_partition_column (bytes : Nat) (reserved fresh : Bool) :
    partition_column bytes reserved fresh ↔ spatialColumn bytes reserved fresh := by
  cases reserved <;> cases fresh <;> simp [partition_column, spatialColumn] <;> omega

theorem a_repeated_column_is_refused (bytes : Nat) (reserved : Bool) :
    ¬partition_column bytes reserved false := by
  simp [link_partition_column, spatialColumn]

#print axioms link_partition_width
#print axioms link_partition_column
#print axioms a_repeated_column_is_refused

end RTDB.Link.spatial_declaration
