import Std

set_option autoImplicit false

/-!
# RTDB.System.RecentCounts

Retention of recent demand for read placement and append capacity.
The per-second total counts all demand even when the map drops a key.
The bounds below concern the size of that map and the total, without claiming exact per-key counts after eviction.
-/

namespace RTDB.System.RecentCounts

def slot (second : Nat) : Nat := second % 60

def live (stamp now : Int) : Prop := 0 ≤ now - stamp ∧ now - stamp < 60

def total (left right : Int) : Int := min (left + right) 18446744073709551615

def advance (stamp second : Nat) (previous count : Int) : Bool × Int :=
  if stamp = second then (false, total previous count) else (true, count)

def full (keys : Nat) : Prop := keys = 64

def contribute (stamp now previous demand : Int) : Option Int :=
  if 0 ≤ now - stamp ∧ now - stamp < 60 then some (total previous demand) else none

def retained (size : Nat) : Nat := min size 64

theorem contributes_iff (stamp now previous demand sum : Int) :
    contribute stamp now previous demand = some sum ↔
      live stamp now ∧ total previous demand = sum := by
  unfold contribute live
  split <;> simp_all

theorem retained_rank (rank size : Nat) :
    rank < retained size ↔ rank < size ∧ rank < 64 := by
  unfold retained
  omega

/-- Larger demand wins. The supplied strict key order breaks ties. -/
def before (left right : Nat) (earlier : Bool) : Prop :=
  right < left ∨ (left = right ∧ earlier = true)

theorem key_only_breaks_ties (count : Nat) (earlier : Bool) :
    before count count earlier ↔ earlier = true := by
  simp [before]

theorem before_trans {a b c : Nat} {ab bc ac : Bool}
    (keys : ab = true → bc = true → ac = true)
    (first : before a b ab) (second : before b c bc) : before a c ac := by
  unfold before at first second ⊢
  rcases first with heavier | ⟨rfl, leftKey⟩ <;> rcases second with more | ⟨rfl, rightKey⟩
  · exact Or.inl (Nat.lt_trans more heavier)
  · exact Or.inl heavier
  · exact Or.inl more
  · exact Or.inr ⟨rfl, keys leftKey rightKey⟩

/-- Every stamp displaced after a full turn is already invisible at this and later observations. -/
theorem overwritten_expired {old fresh now : Int} (turn : old + 60 ≤ fresh) (clock : fresh ≤ now) :
    ¬ live old now := by
  unfold live
  omega

/-- A sample either contributes to the same live second or replaces an expired total entirely. -/
theorem same_slot_step {stamp second : Nat} (clock : stamp ≤ second) (same : slot stamp = slot second)
    (previous count : Int) :
    (live stamp second ∧ advance stamp second previous count = (false, total previous count)) ∨
    (¬ live stamp second ∧ advance stamp second previous count = (true, count)) := by
  by_cases equal : stamp = second
  · exact Or.inl ⟨by unfold live; omega, by simp [advance, equal]⟩
  · have old := Nat.mod_add_div stamp 60
    have fresh := Nat.mod_add_div second 60
    unfold slot at same
    have turn : (stamp : Int) + 60 ≤ (second : Int) := by omega
    exact Or.inr ⟨overwritten_expired turn (Int.le_refl _), by simp [advance, equal]⟩

theorem live_stamps_fit_one_turn {a b now : Int} (left : live a now) (right : live b now) :
    a - b < 60 ∧ b - a < 60 := by
  unfold live at left right
  omega

/-- Grouping nonnegative observations by second cannot change their saturated sum. -/
theorem group_seconds {a b c : Int} (ha : 0 ≤ a) (hc : 0 ≤ c) :
    total (total a b) c = total a (total b c) := by
  unfold total
  omega

/-- Two live buckets contribute precisely their grouped demand, even at saturation. -/
theorem two_contributions {a b now previous first second : Int}
    (ha : live a now) (hb : live b now) (hp : 0 ≤ previous) (hs : 0 ≤ second) :
    (contribute a now previous first).bind (fun sum => contribute b now sum second) =
      some (total previous (total first second)) := by
  unfold live at ha hb
  simp [contribute, ha, hb, group_seconds (b := first) hp hs]

/-- Inserting a missing key after making room retains exactly the smaller of the new size and the bound. -/
theorem inserted_size (keys : Nat) (bounded : keys ≤ 64) :
    (if keys = 64 then keys - 1 else keys) + 1 = min (keys + 1) 64 ∧
    (full keys ↔ min (keys + 1) 64 = keys) := by
  unfold full
  split <;> omega

end RTDB.System.RecentCounts
