import Std
import RTDB.Log.Contract
import Logkeeper.WitnessedTime

/-!
# An erase stamps within a bounded number of rounds

An erase is admitted only at its witness round's ceiling: Logkeeper's `Stamp.assign` over the predecessor floor
(`rtdb_tx::time_window::erase_stamp`).
Every member that the writer decides takes its time from a witness round, so it is assigned at the larger of the floor and
that round's ceiling (`grant_witnessed` with `census_moment = census.max(upper)`).
No host clock enters the floor, which grows only to round ceilings (`floor_after_le`), and an erase stamps at the first
round whose ceiling reaches it (`erase_stamps`, through `Stamp.assign_total`).
The wait is then bounded in rounds by keeper time alone (`erase_stamps_within_rounds`).
Lean was not run on this file.
-/

namespace RTDB.Erase.Rounds

open Logkeeper.WitnessedTime

/-- One member decided on a round with ceiling `c`: assigned at the larger of the floor and the ceiling, which
becomes the next floor. -/
def assign (floor c : Int) : Int := max floor c

/-- The floor after members decided on rounds with ceilings `cs`, in order. -/
def floorAfter (floor : Int) (cs : List Int) : Int := cs.foldl assign floor

/-- **No host clock in the floor.** The floor after any run of rounds is at most a bound on the first floor
and on every round ceiling. -/
theorem floor_after_le {bound : Int} {cs : List Int} :
    ∀ {floor : Int}, floor ≤ bound → (∀ c ∈ cs, c ≤ bound) → floorAfter floor cs ≤ bound := by
  induction cs with
  | nil => intro floor hf _; exact hf
  | cons c cs ih =>
    intro floor hf hc
    show floorAfter (assign floor c) cs ≤ bound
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

/-- **The erase stamps.** An erase decided on a round whose ceiling `c` is at least the first floor and every earlier
ceiling is stamped there: Logkeeper's `Stamp.assign` admits the floor (`assign_total`). -/
theorem erase_stamps {w : Witness} {c floor : Int} {cs : List Int}
    (hc : w.ceiling = some c) (hfloor : floor ≤ c) (hearlier : ∀ x ∈ cs, x ≤ c) :
    (Stamp.assign w (floorAfter floor cs)).isSome = true :=
  Stamp.assign_total hc (floor_after_le hfloor hearlier)

/-- Rounds the writer takes, in order: each with its true begin and its keeper ceiling. -/
structure Round where
  begin : Int
  ceiling : Int

/-- **Bound in rounds.** Under X-7 every round's ceiling lies at or after its true begin and at most `width` after
it. Let the rounds begin at least `spacing ≥ width` apart. Then the erase is stamped by round `j`, as soon as round `j`
begins at or after the first floor. With `spacing > 0` that takes at most `⌈(floor − begin₀) / spacing⌉` rounds
after the first. No later traffic lengthens the wait. -/
theorem erase_stamps_within_rounds {width spacing floor : Int} {rounds : List Round} {r : Round} {w : Witness}
    (sound : ∀ x ∈ rounds ++ [r], x.begin ≤ x.ceiling ∧ x.ceiling ≤ x.begin + width)
    (spaced : ∀ x ∈ rounds, x.begin + spacing ≤ r.begin) (wide : width ≤ spacing)
    (reached : floor ≤ r.begin) (hc : w.ceiling = some r.ceiling) :
    (Stamp.assign w (floorAfter floor (rounds.map Round.ceiling))).isSome = true := by
  have hr := sound r (List.mem_append_right _ (List.mem_singleton_self _))
  refine erase_stamps hc (Int.le_trans reached hr.1) ?_
  intro x hx
  obtain ⟨y, hy, rfl⟩ := List.mem_map.mp hx
  have hy' := sound y (List.mem_append_left _ hy)
  have hs := spaced y hy
  omega

/-- **Countermodel: a member timed by a host clock.** One such member at a clock 10 ahead of
true time (100) leaves a floor of 110, and a round beginning at 105 with ceiling 105 refuses the erase, however long the
keepers' bounds hold. -/
theorem a_host_timed_member_refuses_the_next_round :
    Stamp.assign ⟨none, some 105⟩ (assign 0 110) = none :=
  refused_above rfl (by decide)

/-- **Countermodel: the bound needs `width ≤ spacing`.** Two rounds closer than their width can invert their
ceilings. A ceiling of 130 at begin 100 followed by a round at begin 110 with ceiling 110 refuses the erase on the
later round, though both satisfy X-7 with width 30. -/
theorem close_rounds_can_invert_ceilings :
    Stamp.assign ⟨none, some 110⟩ (floorAfter 0 [130]) = none :=
  refused_above rfl (by decide)

#print axioms erase_stamps
#print axioms erase_stamps_within_rounds

end RTDB.Erase.Rounds
