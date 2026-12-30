import RTDB.Link.Generated
import RTDB.Read.AdapterPage

namespace RTDB.Link.adapter_read_page

open RTDB.Read

theorem link_selector (same : Bool) (pinned least : Option Nat) (position : Nat) :
    selector same pinned least position ↔ WireEvidence.selected same pinned least position := by
  cases pinned <;> cases least <;> simp [selector, WireEvidence.selected, and_assoc]

theorem link_record (eligible early token recipe : Bool) :
    record eligible early token recipe ↔ WireEvidence.recordPair eligible early token recipe := by
  cases eligible <;> cases early <;> cases token <;> cases recipe <;>
    simp [record, WireEvidence.recordPair]

def timeResult : Except AdapterPage.Fault Unit → Except TimeFault Unit
  | .ok x => .ok x
  | .error .opening => .error .Opening
  | .error .interval => .error .Interval

private theorem timeResult_if (p : Prop) [Decidable p] (x y : Except AdapterPage.Fault Unit) :
    timeResult (if p then x else y) = if p then timeResult x else timeResult y := by
  by_cases h : p <;> simp [h]

theorem link_witnessed_time_spec (head : Bool) (tables : Nat) (complete : Bool) (lo hi : Option Int) :
    witnessed_time_spec head tables complete lo hi =
      timeResult (AdapterPage.openingTime head tables complete lo hi) := by
  have h : (((head = true) ∧ (tables = 0)) ∧ (complete = true)) ↔
      (head = true ∧ tables = 0 ∧ complete = true) := and_assoc
  cases lo with
  | none =>
    cases hi with
    | none => rfl
    | some upper =>
      unfold witnessed_time_spec AdapterPage.openingTime
      rw [timeResult_if, timeResult_if]
      simp only [h, timeResult, reduceCtorEq, and_false, ↓reduceIte]
  | some lower =>
    cases hi with
    | none =>
      unfold witnessed_time_spec AdapterPage.openingTime
      rw [timeResult_if, timeResult_if]
      simp only [h, timeResult, reduceCtorEq, false_and, ↓reduceIte]
    | some upper =>
      unfold witnessed_time_spec AdapterPage.openingTime
      rw [timeResult_if, timeResult_if, timeResult_if]
      simp only [h, timeResult, reduceCtorEq, false_and, ↓reduceIte]

theorem link_based (speculative : Bool) (head : Option Nat) (evidence : Bool) (position : Nat) :
    based speculative head evidence position ↔ AdapterPage.based speculative head evidence position := by
  cases speculative <;> simp [based, AdapterPage.based]

theorem link_answers_each (recorded unwitnessed : Bool) (asked answered : Nat) :
    answers_each recorded unwitnessed asked answered ↔
      AdapterPage.answersEach recorded unwitnessed asked answered := by
  cases recorded <;> cases unwitnessed <;>
    simp [answers_each, AdapterPage.answersEach, WireEvidence.permitted]

theorem link_goes_on_at (same : Bool) (position : Nat) (time : Int) (told : Option Int) :
    goes_on_at same position time told ↔ AdapterPage.continuesAt same position time told := by
  simp [goes_on_at, stamp, AdapterPage.continuesAt, AdapterPage.cutTime]

theorem link_may_stop (resumes membership ordered : Bool) :
    may_stop resumes membership ordered ↔ AdapterPage.mayStop resumes membership ordered := by
  simp [may_stop, AdapterPage.mayStop, and_assoc]

theorem link_unranked (resume metadata : Bool) :
    unranked resume metadata ↔ AdapterPage.unranked resume metadata := by
  simp [unranked, AdapterPage.unranked]

theorem link_is_fragment (hasSection rows ranked metadata : Bool) :
    is_fragment hasSection rows ranked metadata ↔ AdapterPage.fragment hasSection rows ranked metadata := by
  simp [is_fragment, AdapterPage.fragment, link_unranked, and_assoc]

theorem link_stands (other : Bool) (position cut : Nat) :
    stands other position cut ↔ AdapterPage.stands other position cut := by
  simp [stands, AdapterPage.stands, gt_iff_lt]

theorem link_is_untouched (committed decided edited : Bool) :
    is_untouched committed decided edited ↔ AdapterPage.untouched committed decided edited := by
  cases decided <;> cases edited <;> simp [is_untouched, AdapterPage.untouched]

theorem link_is_as_sent_spec (sent : Option Bool) (isNull : Bool) :
    is_as_sent_spec sent isNull ↔ AdapterPage.asSent sent isNull := by
  cases sent <;> simp [is_as_sent_spec, AdapterPage.asSent]

def orderOf : AdapterPage.Order → RowOrder
  | .storage => .Storage
  | .unseen => .Unseen
  | .keyed => .Keyed

theorem link_row_order_spec (primary hidden : Bool) :
    row_order_spec primary hidden = orderOf (AdapterPage.rowOrder primary hidden) := by
  cases primary <;> cases hidden <;> simp [row_order_spec, AdapterPage.rowOrder, orderOf]

theorem link_visible_ties (same : Bool) (place start : Option Bool) :
    visible_ties same place start ↔ AdapterPage.visibleTies same place start := by
  simp [visible_ties, AdapterPage.visibleTies, and_assoc]

theorem link_region_prefix_spec (cell : Nat) (place row : List UInt8) :
    region_prefix_spec cell place row = AdapterPage.regionPrefix cell place row := by
  simp [region_prefix_spec, AdapterPage.regionPrefix]

theorem link_region_position (before beyond : Option Bool) :
    region_position before beyond ↔ AdapterPage.regionPosition before beyond := by
  simp [region_position, AdapterPage.regionPosition]

theorem link_fits (framed ceiling : Nat) :
    fits framed ceiling ↔ WireEvidence.frameFits framed ceiling := by
  simp [fits, WireEvidence.frameFits]

theorem link_page_limit (asked : Option Nat) (ceiling : Nat) (host : ceiling < 2 ^ 64) :
    page_limit asked ceiling = AdapterPage.pageLimit asked ceiling := by
  cases asked with
  | none => simp [page_limit, AdapterPage.pageLimit]
  | some n =>
    by_cases h : 0 < n ∧ n ≤ ceiling
    · simp [page_limit, AdapterPage.pageLimit, h, clipUnsigned_nat 64 n (Nat.lt_of_le_of_lt h.2 host)]
    · simp [page_limit, AdapterPage.pageLimit, h]

theorem link_is_plain (same staged continued : Bool) :
    is_plain same staged continued ↔ AdapterPage.plain same staged continued := by
  simp [is_plain, AdapterPage.plain, and_assoc]

theorem link_is_of_page (database : Bool) (position requested : Nat) (table : Bool) :
    is_of_page database position requested table ↔ AdapterPage.ofPage database position requested table := by
  simp [is_of_page, AdapterPage.ofPage, and_assoc]

theorem link_time_of (position : Nat) (time : Int) :
    time_of position time = AdapterPage.cutTime position time := by
  simp [time_of, AdapterPage.cutTime]

#print axioms link_selector
#print axioms link_record
#print axioms link_witnessed_time_spec
#print axioms link_based
#print axioms link_answers_each
#print axioms link_goes_on_at
#print axioms link_may_stop
#print axioms link_unranked
#print axioms link_is_fragment
#print axioms link_stands
#print axioms link_is_untouched
#print axioms link_is_as_sent_spec
#print axioms link_row_order_spec
#print axioms link_visible_ties
#print axioms link_region_prefix_spec
#print axioms link_region_position
#print axioms link_fits
#print axioms link_page_limit
#print axioms link_is_plain
#print axioms link_is_of_page
#print axioms link_time_of

end RTDB.Link.adapter_read_page
