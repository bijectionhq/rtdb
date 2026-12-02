import RTDB.Core.Temporal.Ref

namespace RTDB.Core.Temporal

open RTDB.Core (tMax)

variable {Key Value : Type} [DecidableEq Key] [Ord Key]

omit [Ord Key] in
theorem live_cut_filter (events : List (Event Key Value)) (basis : Basis) :
    liveEvents (events.filter (inCut basis)) basis = liveEvents events basis := by
  simp [liveEvents, List.filter_filter]

theorem rows_cut (events : List (Event Key Value)) (basis : Basis) :
    rows (events.filter (inCut basis)) basis = rows events basis := by
  unfold rows
  rw [live_cut_filter]

theorem suffix_invariance (events suffix : List (Event Key Value)) (basis : Basis)
    (afterCut : ∀ event ∈ suffix, basis.cut < event.time) :
    rows (events ++ suffix) basis = rows events basis := by
  have excluded : suffix.filter (inCut basis) = [] := by
    apply List.filter_eq_nil_iff.mpr
    intro event member
    have := afterCut event member
    simp [inCut, Int.not_le.mpr this]
  rw [← rows_cut (events ++ suffix) basis, List.filter_append, excluded, List.append_nil, rows_cut]

omit [Ord Key] in
theorem gated_erasures (events : List (Event Key Value)) (basis : Basis) (event : Event Key Value) :
    (events.filter (gated basis)).any (erases · event) = events.any (erases · event) := by
  rw [List.any_filter]
  congr 1
  funext addition
  cases op : addition.op <;> simp [gated, erases, op, Operation.isErase, Operation.erasesAt]

omit [Ord Key] in
theorem liveEvents_via_gated_prefix (events : List (Event Key Value)) (basis : Basis) :
    liveEvents events basis =
      ((events.filter (inCut basis)).filter (gated basis)).filter
        (fun event => !event.op.isErase &&
          !(((events.filter (inCut basis)).filter (gated basis)).any (erases · event))) := by
  simp only [liveEvents, gated_erasures]
  simp only [List.filter_filter]
  congr 1
  funext event
  simp only [liveIn, Bool.and_assoc]
  ac_rfl

theorem no_leak (events other : List (Event Key Value)) (basis : Basis)
    (same : (events.filter (inCut basis)).filter (gated basis) =
      (other.filter (inCut basis)).filter (gated basis)) :
    rows events basis = rows other basis := by
  simp only [rows, liveEvents_via_gated_prefix, same]

theorem gate_free_winner (events : List (Event Key Value)) (basis : Basis)
    (iid : Key) (system valid : Int) (belowCap : system < basis.cap) (capBound : basis.cap ≤ tMax) :
    winner events basis iid system valid =
      winner events { basis with cap := tMax } iid system valid := by
  let atPoint : Event Key Value → Bool :=
    fun event => event.iid == iid && event.time ≤ system && event.covers valid
  let throughCut := events.filter (inCut basis)
  have same : (throughCut.filter (liveIn throughCut basis)).filter atPoint =
      (throughCut.filter (liveIn throughCut { basis with cap := tMax })).filter atPoint := by
    simp only [List.filter_filter]
    congr 1
    funext event
    by_cases before : event.time ≤ system
    · have included : event.time < basis.cap := by omega
      have finite : event.time < tMax := by omega
      simp [liveIn, gated, included, finite]
    · simp [atPoint, before]
  unfold winner liveEvents
  change ((throughCut.filter (liveIn throughCut basis)).filter atPoint |>.mergeSort newestFirst).head? =
    ((throughCut.filter (liveIn throughCut { basis with cap := tMax })).filter atPoint |>.mergeSort newestFirst).head?
  rw [same]

omit [DecidableEq Key] [Ord Key] in
theorem cap_is_subcut (events : List (Event Key Value)) (basis : Basis)
    (admitted : basis.cap ≤ basis.cut + 1) :
    (events.filter (inCut basis)).filter (gated basis) =
      events.filter (fun event => event.time < basis.cap ||
        (event.op.isErase && basis.cap ≤ event.time && event.time ≤ basis.cut)) := by
  rw [List.filter_filter]
  congr 1
  funext event
  rw [Bool.eq_iff_iff]
  simp only [inCut, gated, Bool.and_eq_true, Bool.or_eq_true, decide_eq_true_eq]
  by_cases h : event.op.isErase <;> simp [h] <;> omega

omit [DecidableEq Key] [Ord Key] in
theorem earlier_trans {first second third : Event Key Value}
    (firstStep : first.earlier second = true) (secondStep : second.earlier third = true) :
    first.earlier third = true := by
  simp only [Event.earlier, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq, beq_iff_eq] at *
  omega

omit [Ord Key] in
theorem erases_trans {first second third : Event Key Value}
    (firstStep : erases third second = true) (secondStep : erases second first = true) :
    erases third first = true := by
  simp only [erases, Bool.and_eq_true, beq_iff_eq] at *
  have timeOrder : first.time ≤ second.time := by
    have order := secondStep.1.2
    simp [Event.earlier] at order
    omega
  exact ⟨⟨firstStep.1.1.trans secondStep.1.1, earlier_trans secondStep.1.2 firstStep.1.2⟩,
    third.op.erasesAt_downward timeOrder firstStep.2⟩

omit [Ord Key] in
theorem live_excludes_erased {events : List (Event Key Value)} {event eraser : Event Key Value}
    (member : event ∈ liveEvents events basis) (eraserInCut : eraser ∈ events.filter (inCut basis)) :
    erases eraser event = false := by
  rw [Bool.eq_false_iff]
  intro erased
  have someErase : (events.filter (inCut basis)).any (erases · event) = true :=
    List.any_eq_true.mpr ⟨eraser, eraserInCut, erased⟩
  change event ∈ (events.filter (inCut basis)).filter
    (liveIn (events.filter (inCut basis)) basis) at member
  have admitted := (List.mem_filter.mp member).2
  unfold liveIn at admitted
  rw [someErase] at admitted
  simp at admitted

def keepAfterErase [DecidableEq Value] (eraser event : Event Key Value) : Bool :=
  event != eraser && !erases eraser event

omit [Ord Key] in
theorem erase_filter_keeps_other_erasures [DecidableEq Value]
    (history : List (Event Key Value)) (eraser event : Event Key Value)
    (keep : keepAfterErase eraser event = true) :
    (history.filter (keepAfterErase eraser)).any (erases · event) =
      history.any (erases · event) := by
  have notErased : erases eraser event = false := by
    simp [keepAfterErase] at keep
    exact keep.2
  rw [List.any_filter]
  congr 1
  funext other
  cases otherErases : erases other event with
  | false => simp
  | true =>
    have distinct : other ≠ eraser := by
      intro coincides
      simp [coincides, notErased] at otherErases
    have independent : erases eraser other = false := by
      rw [Bool.eq_false_iff]
      intro masks
      have impossible := erases_trans masks otherErases
      simp [notErased] at impossible
    simp [keepAfterErase, distinct, independent]

omit [Ord Key] in
theorem live_after_erasure [DecidableEq Value] (events : List (Event Key Value)) (basis : Basis)
    (eraser : Event Key Value) (inHistory : eraser ∈ events)
    (inBasis : inCut basis eraser = true) (erase : eraser.op.isErase = true) :
    liveEvents (events.filter (keepAfterErase eraser)) basis = liveEvents events basis := by
  have inAdmitted : eraser ∈ events.filter (inCut basis) :=
    List.mem_filter.mpr ⟨inHistory, inBasis⟩
  unfold liveEvents
  have prefixOrder : (events.filter (keepAfterErase eraser)).filter (inCut basis) =
      (events.filter (inCut basis)).filter (keepAfterErase eraser) := by
    simp only [List.filter_filter, Bool.and_comm (inCut basis _) _]
  rw [prefixOrder, List.filter_filter]
  congr 1
  funext event
  cases kept : keepAfterErase eraser event with
  | true =>
    simp only [liveIn, Bool.and_true, erase_filter_keeps_other_erasures _ _ _ kept]
  | false =>
    by_cases atErasure : event = eraser
    · simp [liveIn, atErasure, erase]
    · have covered : erases eraser event = true := by
        simpa [keepAfterErase, atErasure] using kept
      have someErase : (events.filter (inCut basis)).any (erases · event) = true :=
        List.any_eq_true.mpr ⟨eraser, inAdmitted, covered⟩
      simp [liveIn, someErase]

theorem erase_as_if_never [DecidableEq Value] (events : List (Event Key Value)) (basis : Basis)
    (eraser : Event Key Value) (inHistory : eraser ∈ events)
    (inBasis : inCut basis eraser = true) (erase : eraser.op.isErase = true) :
    rows (events.filter (keepAfterErase eraser)) basis = rows events basis := by
  unfold rows
  rw [live_after_erasure events basis eraser inHistory inBasis erase]

theorem erase_as_if_never_bounded [DecidableEq Value] (events : List (Event Key Value))
    (basis : Basis) (eraser : Event Key Value) (bound : Int)
    (history : eraser ∈ events) (inside : inCut basis eraser = true)
    (bounded : eraser.op = .eraseBefore bound) :
    rows (events.filter (keepAfterErase eraser)) basis = rows events basis := by
  apply erase_as_if_never events basis eraser history inside
  simp [bounded, Operation.isErase]

omit [Ord Key] in
theorem liveEvents_perm {events other : List (Event Key Value)}
    (permuted : events.Perm other) (basis : Basis) :
    (liveEvents events basis).Perm (liveEvents other basis) := by
  let first := events.filter (inCut basis)
  let second := other.filter (inCut basis)
  have prefixOrder : first.Perm second := permuted.filter (inCut basis)
  have same : liveIn first basis = liveIn second basis := by
    funext event
    unfold liveIn
    rw [prefixOrder.any_eq]
  change (first.filter (liveIn first basis)).Perm (second.filter (liveIn second basis))
  rw [same]
  exact prefixOrder.filter (liveIn second basis)

theorem perm_invariance {events other : List (Event Key Value)} (permuted : events.Perm other)
    (basis : Basis)
    (ordered : ∀ a b c : Event Key Value, newestFirst a b → newestFirst b c → newestFirst a c)
    (total : ∀ a b : Event Key Value, newestFirst a b || newestFirst b a)
    (unique : ∀ a b : Event Key Value, a ∈ events → b ∈ events →
      newestFirst a b → newestFirst b a → a = b) :
    rows events basis = rows other basis := by
  let first := liveEvents events basis
  let second := liveEvents other basis
  have matching : (first.mergeSort newestFirst).Perm (second.mergeSort newestFirst) :=
    (List.mergeSort_perm first newestFirst).trans
      ((liveEvents_perm permuted basis).trans (List.mergeSort_perm second newestFirst).symm)
  have inHistory : ∀ event ∈ first.mergeSort newestFirst, event ∈ events := by
    intro event member
    have live : event ∈ first := List.mem_mergeSort.mp member
    change event ∈ (events.filter (inCut basis)).filter
      (liveIn (events.filter (inCut basis)) basis) at live
    exact (List.mem_filter.mp (List.mem_filter.mp live).1).1
  have sorted : first.mergeSort newestFirst = second.mergeSort newestFirst :=
    List.Perm.eq_of_pairwise
      (fun a b left right ab ba => unique a b (inHistory a left)
        (inHistory b (matching.mem_iff.mpr right)) ab ba)
      (List.pairwise_mergeSort ordered total first)
      (List.pairwise_mergeSort ordered total second) matching
  unfold rows
  rw [show (liveEvents events basis).mergeSort newestFirst =
    (liveEvents other basis).mergeSort newestFirst from sorted]

theorem restrict_le (events : List (Event Key Value)) (basis : Basis) (earlierCut : Int)
    (cap : basis.cap ≤ earlierCut + 1)
    (noLaterErase : ∀ event ∈ events, earlierCut < event.time → event.time ≤ basis.cut →
      event.op.isErase = false) :
    rows (events.filter (fun event => event.time ≤ earlierCut)) basis = rows events basis := by
  apply no_leak
  simp only [List.filter_filter]
  apply List.filter_congr
  intro event member
  rw [Bool.eq_iff_iff]
  simp only [inCut, Bool.and_eq_true, decide_eq_true_eq]
  constructor
  · rintro ⟨included, atCut, _⟩
    exact ⟨included, atCut⟩
  · rintro ⟨credited, atCut⟩
    refine ⟨credited, atCut, ?_⟩
    by_cases included : event.time ≤ earlierCut
    · exact included
    · have after : earlierCut < event.time := Int.not_le.mp included
      have outside : ¬event.time < basis.cap := by omega
      simp [gated, noLaterErase event member after atCut, outside] at credited

theorem two_coordinates_needed :
    ¬ ∃ read : Int → Option (Event Nat Nat), ∀ cut cap,
      cap ≤ cut + 1 →
      read cap = winner [⟨1, ⟨10, 0⟩, .put 42 ⟨0, 20⟩⟩, ⟨1, ⟨20, 0⟩, .erase⟩]
        ⟨cut, cut, cap⟩ 1 10 5 := by
  rintro ⟨read, agrees⟩
  have before := agrees 10 11 (by decide)
  have after := agrees 20 11 (by decide)
  have impossible := before.symm.trans after
  have witness : winner [⟨1, ⟨10, 0⟩, .put 42 ⟨0, 20⟩⟩, ⟨1, ⟨20, 0⟩, .erase⟩]
      ⟨10, 10, 11⟩ 1 10 5 ≠
    winner [⟨1, ⟨10, 0⟩, .put 42 ⟨0, 20⟩⟩, ⟨1, ⟨20, 0⟩, .erase⟩]
      ⟨20, 20, 11⟩ 1 10 5 := by
    simp [winner, liveEvents, liveIn, inCut, gated, erases, Event.earlier, Event.covers,
      Operation.isErase, Operation.erasesAt, Operation.valid, Event.time, Event.ordinal, Span.mem]
  exact witness impossible

end RTDB.Core.Temporal
