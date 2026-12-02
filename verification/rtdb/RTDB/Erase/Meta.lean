import Std

namespace RTDB.Erase.Meta

structure Builders (Row Schema Stats Estimate Corpus : Type) where
  schema : List Row → Schema
  statistics : List Row → Stats
  estimates : List Row → Estimate
  corpus : List Row → Corpus

def visible (erased : Row → Bool) (rows : List Row) : List Row :=
  rows.filter (fun row => !erased row)

def metadata (builders : Builders Row Schema Stats Estimate Corpus)
    (erased : Row → Bool) (rows : List Row) : Schema × Stats × Estimate × Corpus :=
  let visibleRows := visible erased rows
  (builders.schema visibleRows, builders.statistics visibleRows,
    builders.estimates visibleRows, builders.corpus visibleRows)

theorem visible_without_erased_prefix (erased : Row → Bool) (erasedRows suffix : List Row)
    (allErased : ∀ row ∈ erasedRows, erased row = true) :
    visible erased (erasedRows ++ suffix) = visible erased suffix := by
  induction erasedRows with
  | nil => rfl
  | cons row rest ih =>
      have erasedHead := allErased row (by simp)
      have erasedRest : ∀ r ∈ rest, erased r = true := fun r member =>
        allErased r (by simp [member])
      simpa [visible, erasedHead] using ih erasedRest

theorem meta_noninterference (builders : Builders Row Schema Stats Estimate Corpus)
    (erased : Row → Bool) (left right suffix : List Row)
    (eraseLeft : ∀ row ∈ left, erased row = true) (eraseRight : ∀ row ∈ right, erased row = true) :
    metadata builders erased (left ++ suffix) = metadata builders erased (right ++ suffix) := by
  simp [metadata, visible_without_erased_prefix erased left suffix eraseLeft,
    visible_without_erased_prefix erased right suffix eraseRight]

end RTDB.Erase.Meta
