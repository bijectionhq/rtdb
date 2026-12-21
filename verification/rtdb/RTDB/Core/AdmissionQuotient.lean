import RTDB.Core.Resolve

/-!
The admission observer asks whether a finite schedule is serialized for an
arbitrary map of offered turns. A ticket in this model can have any finite
length. That supply of unused tickets is needed to recover the floor from
eligibility. There is no assumption that every probe is offered by a writer.
-/

set_option autoImplicit false

namespace RTDB.Core.Resolve.Retained
variable {A : Type}

/-- What a candidate predecessor can reveal about the last decision. -/
def acceptsCut (last : Option (Pos × Time)) (p : Pos) (t : Time) : Prop :=
  match last with
  | none => True
  | some (q, u) => q ≤ p ∧ u ≤ t ∧ (q = p → u = t)

/-- A single prefetched decision with a one-tick validity window. Only
the Retained interface is being probed. No native route or application
is required to offer all these decisions. -/
def admissionTurn (A : Type) (k : Slot) (p : Pos) (t : Time) : Turn A :=
  let sample := k.horizon.getD 1 - 1
  let cut : Predecessor := ⟨0, p, t⟩
  ⟨⟨k, [], none, none, none, [], none, none⟩, cut, some ⟨cut, k, []⟩, [], [],
    sample, 1, 0, p + 1, max t sample, some .sourcesRetired, []⟩

def admissionProbe (A : Type) (k : Slot) (p : Pos) (t : Time) : Tx A :=
  let turn := admissionTurn A k p t
  ⟨turn.request, turn.grant, turn.assigned, .sourcesRetired, [], turn.sample⟩

theorem admission_probe_iff (s : State A) (k : Slot) (p : Pos) (t : Time) :
    Serialized (fun _ => some (admissionTurn A k p t)) s [.tx (admissionProbe A k p t)] ↔
      admissible s k ∧ acceptsCut s.lastTx p t := by
  let turn := admissionTurn A k p t
  change serializedOk (fun _ => some turn) s (.tx (admissionProbe A k p t)) ∧ True ↔ _
  rw [and_true, serialized_tx_iff]
  have ready : turn.ready ⟨s.floor, fun _ => none, s.lastTx⟩ = true ↔
      acceptsCut s.lastTx p t := by
    cases last : s.lastTx <;>
      simp [turn, admissionTurn, Turn.ready, acceptsCut, Int.le_max_left, Int.le_max_right] <;> grind
  constructor
  · rintro ⟨vacant, offered, issued, _, ok, _⟩
    cases Option.some.inj issued
    exact ⟨vacant, ready.mp ok⟩
  rintro ⟨free, ok⟩
  refine ⟨free, turn, rfl, rfl, ready.mpr ok, ?_, rfl, rfl⟩
  have live := free.1
  change (checkWindow _ (admissionTurn A k p t)) = _
  cases h : k.horizon with
  | none => simp [checkWindow, admissionTurn, h]
  | some d =>
    have size : min 3600000000 1 = (1 : Nat) := by decide
    cases lo : s.floor <;>
      simp [checkWindow, Turn.window, admissionTurn, h, size, reached, lo] at live ⊢ <;>
      repeat' first | rfl | split | (unfold Time at *; omega)

/-- Every transaction in a legal continuation must already have been
eligible at entry. Neither clock advancement nor redaction opens a slot. -/
theorem serialized_initial {orders : Orders A} {s : State A} {es : List (Event A)}
    (legal : Serialized orders s es) {k : Slot} (asked : k ∈ transactionSlots es) :
    admissible s k := by
  refine ⟨?_, Option.isNone_iff_eq_none.mpr (((serialized_schedule_iff ..).mp legal).1 k asked)⟩
  suffices ∀ (u : State A) (events : List (Event A)), Serialized orders u events →
      k ∈ transactionSlots events → reached u.floor k.horizon ≠ true by
    exact Bool.eq_false_iff.mpr (this s es legal asked)
  intro u events
  induction events generalizing u with
  | nil => simp [transactionSlots]
  | cons e es ih =>
    intro run mem past
    have later := ih _ run.2
    have absent : k ∉ transactionSlots es := fun h => later h (reached_step u _ e past)
    cases e with
    | tx x =>
      change k ∈ x.request.slot :: transactionSlots es at mem
      have same := (List.mem_cons.mp mem).resolve_right absent
      have free := ((serialized_tx_iff ..).mp run.1).1
      rw [same, free.1] at past
      contradiction
    | floor _ | erase _ | restore _ _ => exact absent mem

theorem serialized_transfer {orders : Orders A} {s u : State A} {es : List (Event A)}
    (floor : s.floor = u.floor) (head : s.lastTx = u.lastTx)
    (same : ∀ k ∈ transactionSlots es, admissible s k → admissible u k)
    (legal : Serialized orders s es) : Serialized orders u es := by
  obtain ⟨_, unique, pass⟩ := (serialized_schedule_iff ..).mp legal
  rw [floor, head] at pass
  exact (serialized_schedule_iff ..).mpr ⟨fun k h => Option.isNone_iff_eq_none.mp
    (same k h (serialized_initial legal h)).2, unique, pass⟩

private theorem new_ticket (es : List (Event A)) :
    ∃ n : Nat, ∀ k : Slot, n ≤ k.ticket.length → (project es).rows k = none := by
  suffices ∃ n : Nat, ∀ (s : State A) (k : Slot), n ≤ k.ticket.length →
      s.rows k = none → (es.foldl step s).rows k = none by
    obtain ⟨n, fresh⟩ := this
    exact ⟨n, fun k h => fresh _ k h rfl⟩
  induction es with
  | nil => exact ⟨0, fun _ _ _ free => free⟩
  | cons e es ih =>
    obtain ⟨n, fresh⟩ := ih
    cases e with
    | tx x =>
      refine ⟨n + x.request.slot.ticket.length + 1, ?_⟩
      intro s k size free
      apply fresh _ k (by omega)
      have ne : k ≠ x.request.slot := by intro eq; rw [eq] at size; omega
      exact (different_slot s x k ne).trans free
    | floor _ => exact ⟨n, fun s k h free => fresh _ k h free⟩
    | erase _ | restore _ _ =>
      refine ⟨n, fun s k h free => fresh _ k h ?_⟩
      simp [step, redact, free]

theorem fresh_horizon (es : List (Event A)) (h : Option Time) :
    ∃ k, k.horizon = h ∧ (project es).rows k = none := by
  obtain ⟨n, fresh⟩ := new_ticket es
  exact ⟨⟨none, none, none, false, List.replicate n 0, h⟩, rfl, fresh _ (by simp)⟩

private theorem accepts_some (last : Option (Pos × Time)) :
    ∃ p t, acceptsCut last p t := by
  match last with
  | none => exact ⟨0, 0, trivial⟩
  | some (p, t) => exact ⟨p, t, Nat.le_refl _, Int.le_refl _, fun _ => rfl⟩

private theorem accepts_injective {a b : Option (Pos × Time)}
    (same : ∀ p t, acceptsCut a p t ↔ acceptsCut b p t) : a = b := by
  match a, b with
  | none, none => rfl
  | none, some (p, t) =>
    have bad : t ≤ t - 1 := ((same p (t - 1)).mp trivial).2.1
    unfold Time at *
    omega
  | some (p, t), none =>
    have bad : t ≤ t - 1 := ((same p (t - 1)).mpr trivial).2.1
    unfold Time at *
    omega
  | some (p, t), some (q, u) =>
    have l := (same p t).mp ⟨Nat.le_refl _, Int.le_refl _, fun _ => rfl⟩
    have r := (same q u).mpr ⟨Nat.le_refl _, Int.le_refl _, fun _ => rfl⟩
    have eq := Nat.le_antisymm r.1 l.1
    exact congrArg some (Prod.ext eq (r.2.2 eq))

/-- The eligibility function also determines the floor on finite histories.
For each horizon, a fresh ticket witnesses that the horizon is still open. -/
theorem admissible_floor {xs ys : List (Event A)}
    (same : ∀ k, admissible (project xs) k ↔ admissible (project ys) k) :
    (project xs).floor = (project ys).floor := by
  have horizon : ∀ (es : List (Event A)) h, reached (project es).floor h = false ↔
      ∃ k, k.horizon = h ∧ admissible (project es) k := by
    intro es h
    obtain ⟨k, value, fresh⟩ := fresh_horizon es h
    exact ⟨fun live => ⟨k, value, by rw [value]; exact live, Option.isNone_iff_eq_none.mpr fresh⟩,
      by rintro ⟨j, rfl, available⟩; exact available.1⟩
  have eq : ∀ t, reached (project xs).floor (some t) = false ↔
      reached (project ys).floor (some t) = false := by
    intro t
    rw [horizon, horizon]
    exact exists_congr fun k => and_congr_right (fun _ => same k)
  cases l : (project xs).floor with
  | none =>
    cases r : (project ys).floor with
    | none => rfl
    | some t => simpa [reached, l, r] using eq t
  | some t =>
    cases r : (project ys).floor with
    | none => simpa [reached, l, r] using eq t
    | some u =>
      have one := eq t
      have two := eq u
      simp [reached, l, r] at one two
      exact congrArg some (Int.le_antisymm one two)

/-- One transaction suffices to distinguish any two different admission states. -/
theorem admission_probes_iff (xs ys : List (Event A)) :
    (∀ k p t,
      Serialized (fun _ => some (admissionTurn A k p t)) (project xs) [.tx (admissionProbe A k p t)] ↔
      Serialized (fun _ => some (admissionTurn A k p t)) (project ys) [.tx (admissionProbe A k p t)]) ↔
    (project xs).lastTx = (project ys).lastTx ∧
      ∀ k, admissible (project xs) k ↔ admissible (project ys) k := by
  constructor
  · intro agree
    have probe : ∀ k p t,
        (admissible (project xs) k ∧ acceptsCut (project xs).lastTx p t) ↔
        (admissible (project ys) k ∧ acceptsCut (project ys).lastTx p t) := by
      intro k p t
      rw [← admission_probe_iff, ← admission_probe_iff]
      exact agree k p t
    have same : ∀ k, admissible (project xs) k ↔ admissible (project ys) k := by
      intro k
      obtain ⟨p, t, ok⟩ := accepts_some (project xs).lastTx
      obtain ⟨q, u, good⟩ := accepts_some (project ys).lastTx
      exact ⟨fun h => ((probe k p t).mp ⟨h, ok⟩).1,
        fun h => ((probe k q u).mpr ⟨h, good⟩).1⟩
    refine ⟨accepts_injective ?_, same⟩
    obtain ⟨k, unbounded, free⟩ := fresh_horizon xs none
    have first : admissible (project xs) k := by
      cases h : (project xs).floor <;> simp [admissible, h, unbounded, free, reached]
    intro p t
    simpa only [first, (same k).mp first, true_and] using probe k p t
  · rintro ⟨last, same⟩ k p t
    rw [admission_probe_iff, admission_probe_iff, same k, last]

/-- Admission is a Boolean observation on schedules, with an arbitrary
map of offered turns. A single transaction suffices to tell apart any two
finite histories that a longer mixed schedule could separate. -/
theorem admission_equivalence (xs ys : List (Event A)) :
    (∀ orders es, Serialized orders (project xs) es ↔ Serialized orders (project ys) es) ↔
    (project xs).lastTx = (project ys).lastTx ∧
      ∀ k, admissible (project xs) k ↔ admissible (project ys) k := by
  constructor
  · exact fun agree => (admission_probes_iff xs ys).mp (fun _ _ _ => agree _ _)
  · rintro ⟨last, same⟩ orders es
    have floor := admissible_floor same
    exact ⟨serialized_transfer floor last (fun k _ => (same k).mp),
      serialized_transfer floor.symm last.symm (fun k _ => (same k).mpr)⟩

end RTDB.Core.Resolve.Retained
