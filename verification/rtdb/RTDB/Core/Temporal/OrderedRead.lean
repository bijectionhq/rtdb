import RTDB.Core.Temporal.Fold
import RTDB.Core.Temporal.Laws

namespace RTDB.Core.Temporal

variable [Ord Key] [DecidableEq Key]

private theorem step_requires_order {event : Event Key Value}
    {previous : Option (Cursor Key Value)}
    (continued : step basis previous event ≠ .error .unsorted) :
    previous.all (fun cursor => orderedAfter event cursor.last) = true := by
  cases checked : previous.all (fun cursor => orderedAfter event cursor.last)
  · simp [step, checked] at continued
  · rfl

private theorem foldFrom_acceptance_is_ordered
    {previous : Option (Cursor Key Value)} {events : List (Event Key Value)}
    {resultRows : List (Row Key Value)}
    (accepted : foldFrom basis previous events = .ok resultRows) :
    OrderedFrom (previous.map (·.last)) events := by
  induction events generalizing previous resultRows with
  | nil => trivial
  | cons event rest ih =>
    simp only [foldFrom] at accepted
    cases stepCheck : step basis previous event with
    | error refusal => simp [stepCheck] at accepted
    | ok result =>
      obtain ⟨cursor, produced⟩ := result
      have last := step_preserves_last stepCheck
      have ordered := step_requires_order (basis := basis)
        (previous := previous) (event := event) (by simp [stepCheck])
      cases remaining : foldFrom basis (some cursor) rest with
      | error refusal => simp [stepCheck, remaining] at accepted
      | ok later =>
        exact ⟨by simpa [Option.all_map] using ordered, by simpa [last] using ih remaining⟩

theorem fold_unsorted_refuses {events : List (Event Key Value)}
    (outside : ¬ OrderedFrom none events) :
    fold events basis win = .error .unsorted := by
  unfold fold
  cases computed : foldFrom basis none events with
  | error reason =>
    cases reason with
    | unsorted => rfl
    | erasedSinceBasis => exact False.elim (foldFrom_ne_erasedSinceBasis computed)
  | ok resultRows =>
    exact False.elim (outside (foldFrom_acceptance_is_ordered (previous := none) computed))

omit [DecidableEq Key] in
private theorem orderedAfter_iff {previous event : Event Key Value} :
    orderedAfter event previous = true ↔ compare previous.iid event.iid = .lt ∨
      (compare previous.iid event.iid = .eq ∧ event.earlier previous = true) := by
  cases compared : compare previous.iid event.iid <;> simp [orderedAfter, compared]

omit [DecidableEq Key] in
private theorem orderedAfter_trans [Std.TransOrd Key] [Std.LawfulEqOrd Key]
    {first second third : Event Key Value}
    (firstStep : orderedAfter second first = true) (nextStep : orderedAfter third second = true) :
    orderedAfter third first = true := by
  apply orderedAfter_iff.mpr
  rcases orderedAfter_iff.mp firstStep with smaller | ⟨same, earlier⟩ <;>
    rcases orderedAfter_iff.mp nextStep with later | ⟨sameNext, earlierNext⟩
  · exact Or.inl (Std.TransCmp.lt_trans (cmp := compare) smaller later)
  · exact Or.inl (Std.TransCmp.lt_of_lt_of_eq (cmp := compare) smaller sameNext)
  · exact Or.inl (Std.TransCmp.lt_of_eq_of_lt (cmp := compare) same later)
  · have left := Std.LawfulEqOrd.compare_eq_iff_eq.mp same
    have right := Std.LawfulEqOrd.compare_eq_iff_eq.mp sameNext
    exact Or.inr ⟨Std.LawfulEqOrd.compare_eq_iff_eq.mpr (left.trans right),
      earlier_trans earlierNext earlier⟩

omit [DecidableEq Key] in
theorem orderedFrom_pairwise [Std.TransOrd Key] [Std.LawfulEqOrd Key]
    {events : List (Event Key Value)} :
    OrderedFrom none events ↔ events.Pairwise (fun prior next => orderedAfter next prior = true) := by
  refine ⟨?_, orderedFrom_of_pairwise⟩
  have follow (previous : Option (Event Key Value)) (tail : List (Event Key Value))
      (ordered : OrderedFrom previous tail) :
      tail.Pairwise (fun prior next => orderedAfter next prior = true) ∧
        ∀ event ∈ tail, previous.all (orderedAfter event) = true := by
    induction tail generalizing previous with
    | nil => simp
    | cons current rest ih =>
      obtain ⟨before, after⟩ := ordered
      obtain ⟨restOrdered, forward⟩ := ih (some current) after
      refine ⟨List.pairwise_cons.mpr ⟨forward, restOrdered⟩, ?_⟩
      intro event member
      rcases List.mem_cons.mp member with rfl | inRest
      · exact before
      · cases previous with
        | none => rfl
        | some prior => exact orderedAfter_trans before (forward event inRest)
  exact fun ordered => (follow none events ordered).1

theorem fold_unsorted_pairwise [Std.TransOrd Key] [Std.LawfulEqOrd Key]
    {events : List (Event Key Value)}
    (unsorted : ¬ events.Pairwise (fun prior next => orderedAfter next prior = true)) :
    fold events basis win = .error .unsorted :=
  fold_unsorted_refuses (fun ordered => unsorted (orderedFrom_pairwise.mp ordered))

#print axioms orderedFrom_pairwise
#print axioms fold_unsorted_pairwise
#print axioms fold_unsorted_refuses

end RTDB.Core.Temporal

namespace RTDB.Core.Temporal

/-- EventHeader::precedence, before source and page tie breakers.
The natural number is mathematical only. A packed 128-bit key cannot also
reserve the unpositioned bucket over the entire signed transaction domain. -/
def positionedEvent (iid : Key) (time tx : Int) (ordinal : Nat) (op : Operation Value) :
    Event Key Value :=
  ⟨iid, ⟨time, (tx + 9223372036854775809).toNat * 18446744073709551616 + ordinal⟩, op⟩

theorem positioned_earlier_iff {a b : Int} {i j : Nat}
    (left : -9223372036854775808 ≤ a) (right : -9223372036854775808 ≤ b)
    (small : i < 18446744073709551616) (bounded : j < 18446744073709551616)
    (x y : Key) (s t : Int) (op next : Operation Value) :
    (positionedEvent x s a i op).earlier (positionedEvent y t b j next) = true ↔
      s < t ∨ s = t ∧ (a < b ∨ a = b ∧ i < j) := by
  rw [Event.earlier_sound]
  simp only [Event.time, Event.ordinal, positionedEvent]
  omega

theorem unpositioned_first {tx : Int} (valid : -9223372036854775808 ≤ tx)
    (iid : Key) (time : Int) (commit : Nat) (bound : commit < 4294967296)
    (ordinal : Nat) (op next : Operation Value) :
    (Event.mk iid ⟨time, commit⟩ op).earlier (positionedEvent iid time tx ordinal next) = true := by
  refine Event.earlier_sound.mpr (.inr ⟨rfl, ?_⟩)
  change commit < (tx + 9223372036854775809).toNat * 18446744073709551616 + ordinal
  have positive : 1 ≤ (tx + 9223372036854775809).toNat := by omega
  omega

/-- A positioned page carries the original transaction and operation index.
Neither is computed from its position in a page or in a filtered retry. -/
structure Positioned (Key Value : Type) where
  iid : Key
  time : Int
  tx : Int
  ordinal : Nat
  op : Operation Value
  signed : -9223372036854775808 ≤ tx ∧ tx < 9223372036854775808
  width : ordinal < 18446744073709551616

def Positioned.event (e : Positioned Key Value) : Event Key Value :=
  positionedEvent e.iid e.time e.tx e.ordinal e.op

/-- No two well-formed transaction/ordinal pairs share a packed coordinate.
    This holds even when a page omits all intervening operations. -/
theorem positionedEvent_sound {a b : Int} {i j : Nat}
    (left : -9223372036854775808 ≤ a) (right : -9223372036854775808 ≤ b)
    (small : i < 18446744073709551616) (bounded : j < 18446744073709551616)
    (x y : Key) (s t : Int) (op next : Operation Value) :
    (positionedEvent x s a i op).ordinal = (positionedEvent y t b j next).ordinal ↔
      a = b ∧ i = j := by
  simp only [Event.ordinal, positionedEvent]
  omega

/-- A retry cannot reassign either the position or the payload of an event. -/
theorem Positioned.event_sound (p q : Positioned Key Value) :
    p.event = q.event ↔ p = q := by
  constructor
  · intro same
    have ids := congrArg Event.iid same
    have times := congrArg Event.time same
    have ops := congrArg Event.op same
    have pair := (positionedEvent_sound p.signed.1 q.signed.1 p.width q.width
      p.iid q.iid p.time q.time p.op q.op).mp (congrArg Event.ordinal same)
    change p.iid = q.iid at ids
    change p.time = q.time at times
    change p.op = q.op at ops
    cases p
    cases q
    simp only [Positioned.mk.injEq]
    exact ⟨ids, times, pair.1, pair.2, ops⟩
  · rintro rfl
    rfl

def Positioned.before [Ord Key] (p q : Positioned Key Value) : Prop :=
  compare p.iid q.iid = .lt ∨ compare p.iid q.iid = .eq ∧
    (q.time < p.time ∨ q.time = p.time ∧
      (q.tx < p.tx ∨ q.tx = p.tx ∧ q.ordinal < p.ordinal))

theorem positioned_order [Ord Key] (p q : Positioned Key Value) :
    orderedAfter q.event p.event = true ↔ p.before q := by
  rw [orderedAfter_iff]
  exact or_congr Iff.rfl (and_congr Iff.rfl
    (positioned_earlier_iff q.signed.1 p.signed.1 q.width p.width q.iid p.iid q.time p.time q.op p.op))

theorem positioned_stream_order [Ord Key] (stream : List (Positioned Key Value)) :
    (stream.map Positioned.event).Pairwise (fun prior next => orderedAfter next prior = true) ↔
      stream.Pairwise Positioned.before := by
  have relation : (fun p q : Positioned Key Value => orderedAfter q.event p.event = true) =
      Positioned.before := by
    funext p q
    exact propext (positioned_order p q)
  rw [List.pairwise_map, relation]

open EventAdmission in
theorem positioned_mask_iff (position seen : Nat) (marker row : Positioned Nat Value) :
    hidesVersion [⟨position, marker.time, marker.event.ordinal, marker.iid⟩]
      seen row.iid row.time row.event.ordinal = true ↔
      position ≤ seen ∧ marker.iid = row.iid ∧
        (row.time < marker.time ∨ row.time = marker.time ∧
          (row.tx < marker.tx ∨ row.tx = marker.tx ∧ row.ordinal ≤ marker.ordinal)) := by
  have reverse := positioned_earlier_iff marker.signed.1 row.signed.1 marker.width row.width
    marker.iid row.iid marker.time row.time marker.op row.op
  rw [Event.earlier_sound] at reverse
  simp only [hides_version_iff, List.mem_singleton, exists_eq_left, CapturedErase.covers]
  simp only [Positioned.event, Event.ordinal, Event.time, positionedEvent] at reverse ⊢
  omega

end RTDB.Core.Temporal

namespace RTDB.Core.Temporal

/-- Only the active branch of the decoded header participates in precedence. -/
inductive NativeOrdinal where
  | commit (index : Fin 4294967296)
  | operation (tx : { t : Int // -9223372036854775808 ≤ t ∧ t < 9223372036854775808 })
      (index : Fin 18446744073709551616)

def NativeOrdinal.event (order : NativeOrdinal) (iid : Key) (time : Int)
    (op : Operation Value) : Event Key Value :=
  match order with
  | .commit i => ⟨iid, ⟨time, i.val⟩, op⟩
  | .operation tx i => positionedEvent iid time tx.val i.val op

/-- A repair tie is exactly one source slot and valid start, independently
of payload, interval end, page and the inactive commit column. -/
theorem replay_piece_iff (a b : NativeOrdinal) (x y : Key) (s t lo hi : Int)
    (op next : Operation Value) :
    (x, (a.event x s op).coord, lo) = (y, (b.event y t next).coord, hi) ↔
      x = y ∧ s = t ∧ a = b ∧ lo = hi := by
  cases a with
  | commit i =>
    cases b with
    | commit j =>
      simp only [NativeOrdinal.event, Prod.mk.injEq, Coord.mk.injEq, NativeOrdinal.commit.injEq,
        Fin.ext_iff, and_assoc]
    | operation tx j =>
      have gap := unpositioned_first tx.property.1 x s i.val i.isLt j.val op next
      rw [Event.earlier_sound] at gap
      simp [positionedEvent, Event.time, Event.ordinal] at gap
      simp [NativeOrdinal.event, positionedEvent, Nat.ne_of_lt gap]
  | operation tx i =>
    cases b with
    | commit j =>
      have gap := unpositioned_first tx.property.1 y t j.val j.isLt i.val next op
      rw [Event.earlier_sound] at gap
      simp [positionedEvent, Event.time, Event.ordinal] at gap
      simp [NativeOrdinal.event, positionedEvent, Nat.ne_of_gt gap]
    | operation ty j =>
      have pair := positionedEvent_sound tx.property.1 ty.property.1 i.isLt j.isLt x y s t op next
      simp only [Event.ordinal, positionedEvent] at pair
      simp only [NativeOrdinal.event, positionedEvent, Prod.mk.injEq, Coord.mk.injEq,
        NativeOrdinal.operation.injEq, pair, Subtype.ext_iff, Fin.ext_iff, and_assoc]

/-- Equality of event coordinates recovers both the time and the full
tagged ordinal, even when the keys and operation payloads differ. -/
theorem NativeOrdinal.event_sound (a b : NativeOrdinal) (x y : Key) (s t : Int)
    (op next : Operation Value) :
    (a.event x s op).coord = (b.event y t next).coord ↔ s = t ∧ a = b := by
  have key : (b.event y t next).coord = (b.event x t next).coord := by cases b <;> rfl
  rw [key]
  simpa only [Prod.mk.injEq, true_and, and_true] using
    replay_piece_iff a b x x s t 0 0 op next

/-- `EventHeader::precedence` as numbers: the recorded time, the bucket of the transaction and the ordinal. -/
abbrev Rank := Int × Nat × Nat

def Outranks (x y : Rank) : Prop :=
  y.1 < x.1 ∨ (y.1 = x.1 ∧ (y.2.1 < x.2.1 ∨ (y.2.1 = x.2.1 ∧ y.2.2 < x.2.2)))

def NativeOrdinal.rank (order : NativeOrdinal) (time : Int) : Rank :=
  match order with
  | .commit i => (time, 0, i.val)
  | .operation tx i => (time, (tx.val + 9223372036854775809).toNat, i.val)

/-- One version ranks above another exactly when the model's event is the later one. -/
theorem outranks_iff_later (a b : NativeOrdinal) (x y : Key) (s t : Int) (op next : Operation Value) :
    Outranks (a.rank s) (b.rank t) ↔ (b.event y t next).earlier (a.event x s op) = true := by
  rw [Event.earlier_sound]
  cases a with
  | commit i =>
    have small := i.isLt
    cases b with
    | commit j =>
      simp only [Outranks, NativeOrdinal.rank, NativeOrdinal.event, Event.time, Event.ordinal,
        Nat.lt_irrefl, false_or, true_and]
    | operation ty j =>
      have low := ty.property.1
      simp only [Outranks, NativeOrdinal.rank, NativeOrdinal.event, positionedEvent, Event.time, Event.ordinal]
      omega
  | operation tx i =>
    have low := tx.property.1
    have small := i.isLt
    cases b with
    | commit j =>
      have bound := j.isLt
      simp only [Outranks, NativeOrdinal.rank, NativeOrdinal.event, positionedEvent, Event.time, Event.ordinal]
      omega
    | operation ty j =>
      have floor := ty.property.1
      have bound := j.isLt
      simp only [Outranks, NativeOrdinal.rank, NativeOrdinal.event, positionedEvent, Event.time, Event.ordinal]
      omega

theorem NativeOrdinal.rank_sound (a b : NativeOrdinal) (x y : Key) (s t : Int) (op next : Operation Value) :
    Outranks (a.rank s) (b.rank t) ↔ (b.event y t next).earlier (a.event x s op) = true :=
  outranks_iff_later a b x y s t op next

/-- The version one instant shows: of those that define it, the one of the greatest recorded time, then transaction, then
ordinal. Only pieces of one write share a rank, and of those the first listed wins. -/
def Wins (ranks : List Rank) (defines : Nat → Bool) (i : Nat) : Prop :=
  ∃ x, ranks[i]? = some x ∧ defines i = true ∧
    ∀ j y, j ≠ i → ranks[j]? = some y → defines j = true → Outranks x y ∨ (¬ Outranks y x ∧ i < j)

theorem wins_unique {ranks : List Rank} {defines : Nat → Bool} {i j : Nat}
    (left : Wins ranks defines i) (right : Wins ranks defines j) : i = j := by
  obtain ⟨x, atLeft, leftDefines, overLeft⟩ := left
  obtain ⟨y, atRight, rightDefines, overRight⟩ := right
  by_cases same : i = j
  · exact same
  · have down := overLeft j y (Ne.symm same) atRight rightDefines
    have up := overRight i x same atLeft leftDefines
    simp only [Outranks] at down up
    omega

/-- At one recorded time the transaction decides, and the place in the list does not. -/
theorem an_equal_time_is_decided_by_the_transaction :
    Wins [(5, 1, 0), (5, 2, 0)] (fun _ => true) 1 ∧ ¬ Wins [(5, 1, 0), (5, 2, 0)] (fun _ => true) 0 := by
  have second : Wins [(5, 1, 0), (5, 2, 0)] (fun _ => true) 1 := by
    refine ⟨(5, 2, 0), rfl, rfl, fun j y differs found _ => ?_⟩
    have inside : j < 2 := (List.getElem?_eq_some_iff.mp found).1
    have first : j = 0 := by omega
    subst first
    have same : ((5, 1, 0) : Rank) = y := Option.some.inj found
    subst same
    exact .inl (by simp [Outranks])
  exact ⟨second, fun first => absurd (wins_unique first second) (by decide)⟩

end RTDB.Core.Temporal
