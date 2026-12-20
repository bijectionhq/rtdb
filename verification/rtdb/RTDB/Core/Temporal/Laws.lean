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

theorem no_resurrection {events : List (Event Key Value)} {event eraser : Event Key Value}
    (selected : winner events basis event.iid system valid = some event)
    (admitted : eraser ∈ events.filter (inCut basis)) (sameIid : eraser.iid = event.iid)
    (scope : eraser.op.erasesAt event.time = true) (distinct : eraser.coord ≠ event.coord) :
    eraser.coord < event.coord := by
  have live : event ∈ liveEvents events basis :=
    (List.mem_filter.mp (List.mem_mergeSort.mp (List.mem_of_head? selected))).1
  have survives := live_excludes_erased live admitted
  have noLater : event.earlier eraser = false := by
    simpa [erases, sameIid, scope] using survives
  have notLater : ¬ Coord.Lt event.coord eraser.coord := by
    intro order
    have earlier : event.earlier eraser = true := by
      unfold Event.earlier Event.time Event.ordinal
      rcases order with earlier | ⟨sameTime, earlierOrdinal⟩
      · simp [earlier]
      · simp [sameTime, earlierOrdinal]
    rw [earlier] at noLater
    contradiction
  change Coord.Lt eraser.coord event.coord
  rcases eraser with ⟨_, ⟨eraseTime, eraseOrdinal⟩, _⟩
  rcases event with ⟨_, ⟨eventTime, eventOrdinal⟩, _⟩
  change ¬ (eventTime < eraseTime ∨ eventTime = eraseTime ∧ eventOrdinal < eraseOrdinal) at notLater
  have different : ¬ (eraseTime = eventTime ∧ eraseOrdinal = eventOrdinal) := by
    rintro ⟨rfl, rfl⟩
    exact distinct rfl
  change eraseTime < eventTime ∨ eraseTime = eventTime ∧ eraseOrdinal < eventOrdinal
  rcases Int.lt_trichotomy eraseTime eventTime with earlier | simultaneous | later
  · exact Or.inl earlier
  · rcases Nat.lt_trichotomy eraseOrdinal eventOrdinal with earlier | sameOrdinal | later
    · exact Or.inr ⟨simultaneous, earlier⟩
    · exact False.elim (different ⟨simultaneous, sameOrdinal⟩)
    · exact False.elim (notLater (Or.inr ⟨simultaneous.symm, later⟩))
  · exact False.elim (notLater (Or.inl later))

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

omit [Ord Key] in
private theorem ordinary_does_not_erase {write prior : Event Key Value}
    (ordinary : write.op.isErase = false) : erases write prior = false := by
  cases op : write.op <;> simp [op, Operation.isErase] at ordinary <;>
    simp [erases, op, Operation.erasesAt]

theorem correction_scope (events : List (Event Key Value)) (basis : Basis)
    (write : Event Key Value) (ordinary : write.op.isErase = false)
    (outside : write.covers valid = false ∨ system < write.time) :
    winner (events ++ [write]) basis iid system valid = winner events basis iid system valid := by
  have excluded : (write.iid == iid && write.time ≤ system && write.covers valid) = false := by
    rcases outside with misses | later
    · simp [misses]
    · simp [Int.not_le.mpr later]
  let through := events.filter (inCut basis)
  cases available : inCut basis write with
  | false => simp [winner, liveEvents, available]
  | true =>
    have same : liveIn (through ++ [write]) basis = liveIn through basis := by
      funext event
      simp [liveIn, ordinary_does_not_erase (prior := event) ordinary]
    simp [winner, liveEvents, available, show events.filter (inCut basis) = through from rfl, same, excluded]

def visibleValue [DecidableEq Key] [Ord Key] (events : List (Event Key Value)) (basis : Basis)
    (iid : Key) (system valid : Int) : Option Value :=
  (winner events basis iid system valid).bind fun event =>
    match event.op with
    | .put value _ => some value
    | _ => none

theorem delete_wins {events : List (Event Key Value)} {event : Event Key Value}
    (latest : winner events basis iid system valid = some event)
    (deletes : event.op = .delete span) : visibleValue events basis iid system valid = none := by
  simp [visibleValue, latest, deletes]

omit [DecidableEq Key] [Ord Key] in
private theorem foldCeiling_lower (events : List (Event Key Value)) (initial valid lower : Int)
    (initialAtLeast : lower ≤ initial)
    (after : ∀ event ∈ events, event.covers valid = true → lower ≤ event.time) :
    lower ≤ events.foldl (fun ceiling event => if event.covers valid then min ceiling event.time else ceiling)
      initial := by
  induction events generalizing initial with
  | nil => exact initialAtLeast
  | cons event rest ih =>
    simp only [List.foldl_cons]
    apply ih _ _ (fun candidate member => after candidate (by simp [member]))
    split
    · exact Int.le_min.mpr ⟨initialAtLeast, after event (by simp) ‹_›⟩
    · exact initialAtLeast

omit [DecidableEq Key] [Ord Key] in
private theorem foldCeiling_upper (events : List (Event Key Value)) (initial valid : Int) :
    events.foldl (fun ceiling event => if event.covers valid then min ceiling event.time else ceiling)
      initial ≤ initial := by
  induction events generalizing initial with
  | nil => exact Int.le_refl _
  | cons event rest ih =>
    simp only [List.foldl_cons]
    split
    · exact Int.le_trans (ih _) (Int.min_le_left ..)
    · exact ih _

omit [DecidableEq Key] [Ord Key] in
private theorem foldCeiling_le_witness (events : List (Event Key Value))
    (initial valid : Int) {event : Event Key Value}
    (member : event ∈ events) (cover : event.covers valid = true) :
    events.foldl (fun ceiling event => if event.covers valid then min ceiling event.time else ceiling)
      initial ≤ event.time := by
  induction events generalizing initial with
  | nil => simp at member
  | cons first rest ih =>
    simp only [List.mem_cons] at member
    simp only [List.foldl_cons]
    rcases member with rfl | inRest
    · simp only [cover, ↓reduceIte]
      exact Int.le_trans (foldCeiling_upper _ _ _) (Int.min_le_right ..)
    · exact ih _ inRest

omit [DecidableEq Key] [Ord Key] in
theorem same_batch (later : List (Event Key Value)) (event overwrite : Event Key Value)
    (same : overwrite.time = event.time) (atPoint : overwrite.covers valid = true)
    (present : overwrite ∈ later) (addressable : event.time < tMax)
    (laterCoords : ∀ candidate ∈ later, event.earlier candidate = true) :
    sysTo later valid = event.time := by
  unfold sysTo
  apply Int.le_antisymm
  · simpa [same] using foldCeiling_le_witness later tMax valid present atPoint
  · apply foldCeiling_lower later tMax valid event.time (Int.le_of_lt addressable)
    intro candidate member _
    have preceding := laterCoords candidate member
    simp [Event.earlier] at preceding
    omega

omit [DecidableEq Key] [Ord Key] in
theorem same_batch_suppresses_row {event overwrite : Event Key Value}
    {value : Value} {span : Span} {later : List (Event Key Value)}
    (operation : event.op = .put value span) (proper : span.lo ≤ span.hi)
    (same : overwrite.time = event.time) (atPoint : overwrite.covers valid = true)
    (present : overwrite ∈ later) (addressable : event.time < tMax)
    (laterCoords : ∀ candidate ∈ later, event.earlier candidate = true) :
    ¬ ∃ row ∈ rowsFor event later, row.valid.mem valid ∧ row.system.mem system := by
  rw [rowsFor_covers operation proper later valid system,
    same_batch later event overwrite same atPoint present addressable laterCoords]
  omega

theorem constant_between_breakpoints (events : List (Event Key Value)) (basis : Basis)
    {system laterSystem valid laterValid : Int} (systemOrder : system ≤ laterSystem) (validOrder : valid ≤ laterValid)
    (noWrite : ∀ event ∈ events, ¬ (system < event.time ∧ event.time ≤ laterSystem))
    (noEndpoint : ∀ event ∈ events, ∀ span, event.op.valid = some span →
      ¬ (valid < span.lo ∧ span.lo ≤ laterValid) ∧ ¬ (valid < span.hi ∧ span.hi ≤ laterValid)) :
    winner events basis iid system valid = winner events basis iid laterSystem laterValid := by
  unfold winner
  apply congrArg (fun candidates : List (Event Key Value) => (candidates.mergeSort newestFirst).head?)
  apply List.filter_congr
  intro event member
  have inHistory : event ∈ events := by
    change event ∈ (events.filter (inCut basis)).filter _ at member
    exact (List.mem_filter.mp (List.mem_filter.mp member).1).1
  have write := noWrite event inHistory
  have sameSystem : (event.time ≤ system) ↔ event.time ≤ laterSystem := by omega
  have sameValid : event.covers valid = event.covers laterValid := by
    cases supported : event.op.valid with
    | none => simp [Event.covers, supported]
    | some span =>
      obtain ⟨lo, hi⟩ := noEndpoint event inHistory span supported
      have samePoint : span.mem valid ↔ span.mem laterValid := by
        change ¬ (valid < (span.lo : Int) ∧ (span.lo : Int) ≤ laterValid) at lo
        change ¬ (valid < (span.hi : Int) ∧ (span.hi : Int) ≤ laterValid) at hi
        change (span.lo ≤ valid ∧ valid < span.hi) ↔
          (span.lo ≤ laterValid ∧ laterValid < span.hi)
        constructor
        · rintro ⟨afterStart, beforeEnd⟩
          exact ⟨Int.le_trans afterStart validOrder,
            Int.lt_of_not_ge (fun crossed => hi ⟨beforeEnd, crossed⟩)⟩
        · rintro ⟨afterStart, beforeEnd⟩
          exact ⟨Int.le_of_not_gt (fun crossed => lo ⟨crossed, afterStart⟩),
            Int.lt_of_le_of_lt validOrder beforeEnd⟩
      simp [Event.covers, supported, samePoint]
  simp [sameSystem, sameValid]

theorem settled_past (events : List (Event Key Value)) (basis : Basis) (earlierCut : Int)
    (ordered : earlierCut ≤ basis.cut) (cap : basis.cap ≤ earlierCut + 1)
    (noLaterErase : ∀ event ∈ events, earlierCut < event.time → event.time ≤ basis.cut →
      event.op.isErase = false) :
    rows events {basis with cut := earlierCut} = rows events basis := by
  have earlier : (events.filter (inCut {basis with cut := earlierCut})).filter
      (gated {basis with cut := earlierCut}) = (events.filter (inCut basis)).filter (gated basis) := by
    rw [List.filter_filter, List.filter_filter]
    apply List.filter_congr
    intro event member
    rw [Bool.eq_iff_iff]
    simp only [inCut, Bool.and_eq_true, decide_eq_true_eq]
    constructor
    · rintro ⟨within, atCut⟩
      exact ⟨within, Int.le_trans atCut ordered⟩
    · rintro ⟨within, atCut⟩
      refine ⟨within, ?_⟩
      by_cases before : event.time ≤ earlierCut
      · exact before
      · have later : earlierCut < event.time := Int.not_le.mp before
        have capped : ¬ event.time < basis.cap := by omega
        simp [gated, noLaterErase event member later atCut, capped] at within
  simp only [rows, liveEvents_via_gated_prefix, earlier]

theorem read_your_writes [Std.LawfulEqOrd Key]
    (events : List (Event Key Value)) (basis : Basis) (write : Event Key Value)
    (atHead : write.time ≤ basis.cut) (defaultCap : basis.cap = basis.cut + 1)
    (written : write.op = .put value ⟨write.time, tMax⟩) (member : write ∈ events)
    (clockAddressable : query_clock observed basis.cut < tMax)
    (noErase : ∀ candidate ∈ events, candidate.time ≤ basis.cut → erases candidate write = false)
    (noOverwrite : ∀ candidate ∈ events, candidate.time ≤ basis.cut →
      candidate.iid = write.iid → candidate.covers (query_clock observed basis.cut) = true →
      write.earlier candidate = false)
    (ordered : ∀ a b c : Event Key Value, newestFirst a b → newestFirst b c → newestFirst a c)
    (total : ∀ a b : Event Key Value, newestFirst a b || newestFirst b a)
    (unique : ∀ a b : Event Key Value, a ∈ events → b ∈ events →
      newestFirst a b → newestFirst b a → a = b) :
    visibleValue events basis write.iid basis.cut (query_clock observed basis.cut) = some value := by
  let readClock := query_clock observed basis.cut
  let admitted := (liveEvents events basis).filter
    (fun candidate => candidate.iid == write.iid && candidate.time ≤ basis.cut && candidate.covers readClock)
  have afterStart : write.time ≤ readClock := Int.le_trans atHead (query_clock_ge_cut ..)
  have writeCovers : write.covers readClock = true := by
    simp [Event.covers, written, Operation.valid, Span.mem, afterStart, show readClock < tMax from clockAddressable]
  have insideCap : write.time < basis.cap := by omega
  have writeAdmitted : write ∈ admitted := by
    simp [admitted, liveEvents, liveIn, gated, inCut, member, atHead, writeCovers,
      insideCap, written, Operation.isErase]
    exact noErase
  have sorted := List.pairwise_mergeSort ordered total admitted
  have writeSorted : write ∈ admitted.mergeSort newestFirst := List.mem_mergeSort.mpr writeAdmitted
  have latest : (admitted.mergeSort newestFirst).head? = some write := by
    cases orderList : admitted.mergeSort newestFirst with
    | nil => simp [orderList] at writeSorted
    | cons first tail =>
      have firstSorted : first ∈ admitted.mergeSort newestFirst := by
        rw [orderList]
        exact List.mem_cons_self
      have firstMember := List.mem_mergeSort.mp firstSorted
      have proper : first ∈ liveEvents events basis := (List.mem_filter.mp firstMember).1
      have included : first ∈ (events.filter (inCut basis)).filter
          (liveIn (events.filter (inCut basis)) basis) := proper
      have firstIn : first ∈ events := (List.mem_filter.mp (List.mem_filter.mp included).1).1
      have firstEligible : (first.iid == write.iid && first.time ≤ basis.cut && first.covers readClock) = true :=
        (List.mem_filter.mp firstMember).2
      have eligible : first.iid = write.iid ∧ first.time ≤ basis.cut ∧ first.covers readClock = true := by
        simpa [and_assoc] using firstEligible
      have sameIid : compare write.iid first.iid = .eq :=
        Std.LawfulEqOrd.compare_eq_iff_eq.mpr eligible.1.symm
      have older : newestFirst write first = true := by
        simp [newestFirst, sameIid, noOverwrite first firstIn eligible.2.1 eligible.1 eligible.2.2]
      have occurs : write = first ∨ write ∈ tail := by simpa [orderList] using writeSorted
      rcases occurs with equal | remaining
      · simp [equal]
      · rw [orderList] at sorted
        have firstBefore := (List.pairwise_cons.mp sorted).1 write remaining
        have equal := unique write first member firstIn older firstBefore
        simp [equal]
  change (admitted.mergeSort newestFirst).head?.bind _ = some value
  simp [latest, written]

omit [Ord Key] in
theorem liveEvents_for_iid (events : List (Event Key Value)) (basis : Basis) (iid : Key) :
    (liveEvents events basis).filter (·.iid == iid) =
      liveEvents (events.filter (·.iid == iid)) basis := by
  let through := events.filter (inCut basis)
  let sameIid := fun event : Event Key Value => event.iid == iid
  have samePrefix : (events.filter sameIid).filter (inCut basis) = through.filter sameIid := by
    simp [through, List.filter_filter, Bool.and_comm]
  unfold liveEvents
  change (through.filter (liveIn through basis)).filter sameIid =
    ((events.filter sameIid).filter (inCut basis)).filter _
  rw [samePrefix]
  have reorder : (through.filter (liveIn through basis)).filter sameIid =
      (through.filter sameIid).filter (liveIn through basis) := by
    simp [List.filter_filter, Bool.and_comm]
  rw [reorder]
  apply List.filter_congr
  intro event member
  have eventId : event.iid = iid := by simpa [sameIid] using (List.mem_filter.mp member).2
  have eraseMask : (through.filter sameIid).any (erases · event) = through.any (erases · event) := by
    rw [Bool.eq_iff_iff, List.any_eq_true, List.any_eq_true]
    constructor
    · rintro ⟨eraser, filtered, erasesEvent⟩
      exact ⟨eraser, (List.mem_filter.mp filtered).1, erasesEvent⟩
    · rintro ⟨eraser, original, erasesEvent⟩
      have erasesIid : eraser.iid = event.iid := by
        simp [erases, and_assoc] at erasesEvent
        exact erasesEvent.1
      refine ⟨eraser, List.mem_filter.mpr ⟨original, ?_⟩, erasesEvent⟩
      simp [sameIid, erasesIid, eventId]
  simp [liveIn, eraseMask]

omit [DecidableEq Key] [Ord Key] in
private theorem rowsFor_iid {event : Event Key Value} {later : List (Event Key Value)}
    {row : Row Key Value} (member : row ∈ rowsFor event later) : row.iid = event.iid := by
  cases op : event.op <;> simp only [rowsFor, op] at member
  all_goals try contradiction
  obtain ⟨cell, _, emitted⟩ := List.mem_filterMap.mp member
  rcases cell with ⟨valid, ceiling⟩
  dsimp at emitted
  split at emitted
  · cases emitted
    rfl
  · contradiction

private theorem filtered_live_sort (events : List (Event Key Value)) (basis : Basis) (iid : Key)
    (ordered : ∀ a b c : Event Key Value, newestFirst a b → newestFirst b c → newestFirst a c)
    (total : ∀ a b : Event Key Value, newestFirst a b || newestFirst b a)
    (unique : ∀ a b : Event Key Value, a ∈ events → b ∈ events →
      newestFirst a b → newestFirst b a → a = b) :
    ((liveEvents events basis).mergeSort newestFirst).filter (·.iid == iid) =
      (liveEvents (events.filter (·.iid == iid)) basis).mergeSort newestFirst := by
  let active := liveEvents events basis
  let selected := active.filter (·.iid == iid)
  rw [← liveEvents_for_iid]
  have permutation : ((active.mergeSort newestFirst).filter (·.iid == iid)).Perm
      (selected.mergeSort newestFirst) :=
    ((List.mergeSort_perm active newestFirst).filter (·.iid == iid)).trans
      (List.mergeSort_perm selected newestFirst).symm
  have inHistory : ∀ event ∈ active.mergeSort newestFirst, event ∈ events := by
    intro event member
    have selected : event ∈ active := List.mem_mergeSort.mp member
    exact (List.mem_filter.mp (List.mem_filter.mp selected).1).1
  exact List.Perm.eq_of_pairwise
    (fun a b left right ab ba => unique a b (inHistory a (List.mem_filter.mp left).1)
      (inHistory b (List.mem_filter.mp (permutation.mem_iff.mpr right)).1) ab ba)
    ((List.pairwise_mergeSort ordered total active).filter _)
    (List.pairwise_mergeSort ordered total selected) permutation

theorem per_entity (events : List (Event Key Value)) (basis : Basis) (iid : Key)
    (ordered : ∀ a b c : Event Key Value, newestFirst a b → newestFirst b c → newestFirst a c)
    (total : ∀ a b : Event Key Value, newestFirst a b || newestFirst b a)
    (unique : ∀ a b : Event Key Value, a ∈ events → b ∈ events →
      newestFirst a b → newestFirst b a → a = b) :
    (rows events basis).filter (·.iid == iid) = rows (events.filter (·.iid == iid)) basis := by
  let active := (liveEvents events basis).mergeSort newestFirst
  let sameIid := fun event : Event Key Value => event.iid == iid
  let render := fun (order : List (Event Key Value)) event =>
    rowsFor event (order.filter fun later => later.iid == event.iid && event.earlier later)
  have filtered := filtered_live_sort events basis iid ordered total unique
  unfold rows
  rw [← filtered, List.filter_flatMap]
  change active.flatMap (fun event => (render active event).filter (·.iid == iid)) =
    (active.filter sameIid).flatMap (render (active.filter sameIid))
  have perEvent : ∀ event, (render active event).filter (·.iid == iid) =
      if sameIid event then render (active.filter sameIid) event else [] := by
    intro event
    by_cases same : event.iid = iid
    · have kept : (render active event).filter (·.iid == iid) = render active event := by
        apply List.filter_eq_self.mpr
        intro row member
        simp [rowsFor_iid member, same]
      have sameInput : render (active.filter sameIid) event = render active event := by
        unfold render
        congr 1
        rw [List.filter_filter]
        apply List.filter_congr
        intro candidate _
        simp [sameIid, same, Bool.and_comm]
      simp [kept, sameInput, sameIid, same]
    · have skipped : (render active event).filter (·.iid == iid) = [] := by
        apply List.filter_eq_nil_iff.mpr
        intro row member
        simp [rowsFor_iid member, same]
      simp [skipped, sameIid, same]
  rw [show (fun event => (render active event).filter (·.iid == iid)) = _ from funext perEvent]
  have filterInputs (f : Event Key Value → List (Row Key Value)) (all : List (Event Key Value)) :
      all.flatMap (fun event => if sameIid event then f event else []) = (all.filter sameIid).flatMap f := by
    induction all with
    | nil => rfl
    | cons event rest ih =>
      cases matchId : sameIid event <;> simp [matchId, ih]
  exact filterInputs _ _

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

omit [Ord Key] in
theorem keepAfterErase_sound [DecidableEq Value] {a e : Event Key Value} (foreign : a.iid ≠ e.iid) :
    keepAfterErase a e = true := by
  have distinct : e ≠ a := fun h => foreign (congrArg Event.iid h.symm)
  simp [keepAfterErase, distinct, erases, foreign]

theorem visibleValue_sound {es : List (Event Key Value)} {basis : Basis} {iid : Key}
    {system valid : Int} {v : Value} (h : visibleValue es basis iid system valid = some v) :
    ∃ e ∈ liveEvents es basis, e.iid = iid ∧ e.time ≤ system ∧
      ∃ s, e.op = .put v s ∧ s.mem valid := by
  cases hw : winner es basis iid system valid with
  | none => simp [visibleValue, hw] at h
  | some e =>
    obtain ⟨live, same, time, covers⟩ := winner_sound hw
    cases op : e.op with
    | put value s =>
      have eq : value = v := by simpa [visibleValue, hw, op] using h
      exact ⟨e, live, same, time, s, eq ▸ op, by simpa [Event.covers, op, Operation.valid, Option.any] using covers⟩
    | _ => simp [visibleValue, hw, op] at h

end RTDB.Core.Temporal
