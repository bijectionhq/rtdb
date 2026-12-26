import Std
import Logkeeper.WitnessedTime

/-!
# The erase hold (Phase 21 lane 01, Phase 20 history 2)

An erase is admitted only at its witness round's ceiling: Logkeeper's `Stamp.assign` over the predecessor floor
(`rtdb_tx::time_window::erase_stamp`).
Before the hold, a member on the append-bound path was assigned from the host wall clock, so a clock leading true time
kept the floor above every later ceiling for as long as such traffic continued.
While an erase waits (`rtdb_writer` `pipeline::writer::erase_hold::EraseHold`), every member is decided on a witness
round and assigned at the larger of the floor and that round's ceiling (`grant_at_floor(census_moment.max(now))` with
`census_moment = census.max(upper)`).
No host clock enters the floor, which grows only to round ceilings (`held_floor_le`), and the erase stamps at the first
round whose ceiling reaches it (`held_erase_stamps`, through `Stamp.assign_total`).
The wait is then bounded in rounds by keeper time alone (`held_erase_stamps_within_rounds`).
-/

namespace RTDB.Erase.Hold

open Logkeeper.WitnessedTime

inductive Wait where
  | free
  | dated (deadline : Int)
  | unbounded

inductive Member where
  | pending (deadline : Option Int)
  | erased
  | other

def decision (mayErase decided : Bool) : Member :=
  if decided = true ∧ mayErase = true then .erased else .other

def advance (prior : Wait) : Member → Wait
  | .erased => .free
  | .other => prior
  | .pending none => .unbounded
  | .pending (some proposed) =>
    match prior with
    | .unbounded => .unbounded
    | .free => .dated proposed
    | .dated old => .dated (max old proposed)

def Active (lower : Option Int) : Wait → Prop
  | .free => False
  | .unbounded => True
  | .dated deadline => ∀ lo, lower = some lo → lo < deadline

def MayAppend (allowed waits erases : Bool) : Prop :=
  allowed = true ∧ waits = false ∧ erases = false

theorem missed_erase_preserves_hold (prior : Wait) :
    advance prior (decision true false) = prior := by
  simp [advance, decision]

theorem another_refusal_preserves_hold {prior : Wait} {lower : Option Int}
    (active : Active lower prior) (proposed : Option Int) :
    Active lower (advance prior (.pending proposed)) := by
  cases proposed with
  | none => exact True.intro
  | some deadline =>
    cases prior with
    | free => exact False.elim active
    | unbounded => exact True.intro
    | dated old =>
      intro lo read
      exact Int.lt_of_lt_of_le (active lo read) (Int.le_max_left old deadline)

/-- No clock reading can discharge a refusal whose bound could not be armed.
A missed read or another refusal leaves that obligation in force. -/
theorem unbounded_needs_decision (member : Member) (waiting : member ≠ .erased)
    (lower : Option Int) {allowed waits erases : Bool}
    (observed : waits = true ↔ Active lower (advance .unbounded member)) :
    ¬ MayAppend allowed waits erases := by
  have active : Active lower (advance .unbounded member) := by
    cases member with
    | erased => exact False.elim (waiting rfl)
    | other => exact True.intro
    | pending proposal => cases proposal <;> exact True.intro
  intro allowedNow
  have both : true = false := (observed.mpr active).symm.trans allowedNow.2.1
  cases both

#print axioms missed_erase_preserves_hold
#print axioms another_refusal_preserves_hold
#print axioms unbounded_needs_decision

/-- One held member decided on a round with ceiling `c`: assigned at the larger of the floor and the ceiling, which
becomes the next floor. -/
def assign (floor c : Int) : Int := max floor c

/-- The floor after held members decided on rounds with ceilings `cs`, in order. -/
def held (floor : Int) (cs : List Int) : Int := cs.foldl assign floor

/-- **No host clock in the held floor.** The floor after any run of held rounds is at most a bound on the floor at the
hold and on every round ceiling. -/
theorem held_floor_le {bound : Int} {cs : List Int} :
    ∀ {floor : Int}, floor ≤ bound → (∀ c ∈ cs, c ≤ bound) → held floor cs ≤ bound := by
  induction cs with
  | nil => intro floor hf _; exact hf
  | cons c cs ih =>
    intro floor hf hc
    show held (assign floor c) cs ≤ bound
    exact ih (floor := assign floor c) (Int.max_le.mpr ⟨hf, hc c (List.mem_cons_self ..)⟩)
      (fun x hx => hc x (List.mem_cons_of_mem _ hx))

/-- A floor past a witness's ceiling is refused, never stepped past: Logkeeper's `assign_spec` read backwards. -/
theorem refused_above {w : Witness} {c floor : Int} (hc : w.ceiling = some c) (above : c < floor) :
    Stamp.assign w floor = none := by
  cases h : Stamp.assign w floor with
  | none => rfl
  | some s =>
    obtain ⟨hceil, htime, hfloor⟩ := Stamp.assign_spec h
    have : c = s.ceiling := Option.some.inj (hc.symm.trans hceil)
    omega

/-- **The erase stamps under the hold.** An erase decided on a round whose ceiling `c` is at least the floor at the hold
and every earlier held ceiling is stamped there: Logkeeper's `Stamp.assign` admits the held floor (`assign_total`). -/
theorem held_erase_stamps {w : Witness} {c floor : Int} {cs : List Int}
    (hc : w.ceiling = some c) (hfloor : floor ≤ c) (hearlier : ∀ x ∈ cs, x ≤ c) :
    (Stamp.assign w (held floor cs)).isSome = true :=
  Stamp.assign_total hc (held_floor_le hfloor hearlier)

/-- Rounds the writer takes under the hold, in order: each with its true begin and its keeper ceiling. -/
structure Round where
  begin : Int
  ceiling : Int

/-- **Bound in rounds.** Under X-7 every held round's ceiling lies at or after its true begin and at most `width` after
it. Let the rounds begin at least `spacing ≥ width` apart. Then the erase is stamped by round `j`, as soon as round `j`
begins at or after the floor at the hold. With `spacing > 0` that takes at most `⌈(floor − begin₀) / spacing⌉` rounds
after the first. The host clock's lead enters only through that floor, which is frozen once the hold arms: the wait no
longer grows with traffic. -/
theorem held_erase_stamps_within_rounds {width spacing floor : Int} {rounds : List Round} {r : Round} {w : Witness}
    (sound : ∀ x ∈ rounds ++ [r], x.begin ≤ x.ceiling ∧ x.ceiling ≤ x.begin + width)
    (spaced : ∀ x ∈ rounds, x.begin + spacing ≤ r.begin) (wide : width ≤ spacing)
    (reached : floor ≤ r.begin) (hc : w.ceiling = some r.ceiling) :
    (Stamp.assign w (held floor (rounds.map Round.ceiling))).isSome = true := by
  have hr := sound r (List.mem_append_right _ (List.mem_singleton_self _))
  refine held_erase_stamps hc (Int.le_trans reached hr.1) ?_
  intro x hx
  obtain ⟨y, hy, rfl⟩ := List.mem_map.mp hx
  have hy' := sound y (List.mem_append_left _ hy)
  have hs := spaced y hy
  omega

/-- **Countermodel: without the hold the floor follows the wall clock.** One wall-clock member at a clock 10 ahead of
true time (100) leaves a floor of 110, and a round beginning at 105 with ceiling 105 refuses the erase, however long the
keepers' bounds hold. -/
theorem wall_member_refuses_the_next_round :
    Stamp.assign ⟨none, some 105⟩ (assign 0 110) = none :=
  refused_above rfl (by decide)

/-- **Countermodel: the bound needs `width ≤ spacing`.** Two held rounds closer than their width can invert their
ceilings. A ceiling of 130 at begin 100 followed by a round at begin 110 with ceiling 110 refuses the erase on the
later round, though both satisfy X-7 with width 30. -/
theorem close_rounds_can_invert_ceilings :
    Stamp.assign ⟨none, some 110⟩ (held 0 [130]) = none :=
  refused_above rfl (by decide)

#print axioms held_erase_stamps
#print axioms held_erase_stamps_within_rounds

end RTDB.Erase.Hold
