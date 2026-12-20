import Std

set_option autoImplicit false

/-!
The grouped witness in typed/src/summary_witness.rs stores multiplicities
of admitted field tuples, with zero represented by absence.
An occurrence can contribute to several dependencies.
Coverage belongs to the source of the signed images, before aggregation.
All rows here have already passed selection and scope admission.
Integer arithmetic describes successful checked updates only.
-/
namespace RTDB.Read.Maintenance

variable {Row Key Group Answer : Type}

abbrev Bag (Key : Type) := Key → Int

def derive (weight : Row → Key → Int) (rows : List Row) (k : Key) : Int :=
  (rows.map (fun r => weight r k)).sum

structure Delta (Row : Type) where
  removed : List Row
  added : List Row

/-- The same untouched occurrences remain on both sides.
For a label or selection change this includes the induced exits and entries,
even for rows whose stored payload did not change.
Each side may also include the same transient occurrences, which cancel. -/
def Covers (before after : List Row) (d : Delta Row) : Prop :=
  ∃ shared transient : List Row,
    (before ++ transient).Perm (shared ++ d.removed) ∧
    (after ++ transient).Perm (shared ++ d.added)

def patch (weight : Row → Key → Int) (seed : Bag Key) (d : Delta Row) : Bag Key :=
  fun k => seed k + (derive weight d.added k - derive weight d.removed k)

private theorem perm_derive (weight : Row → Key → Int) (k : Key)
    {xs ys : List Row} (h : xs.Perm ys) : derive weight xs k = derive weight ys k := by
  induction h with
  | nil => rfl
  | cons _ _ ih => simp only [derive, List.map_cons, List.sum_cons] at *; omega
  | swap _ _ _ => simp only [derive, List.map_cons, List.sum_cons]; omega
  | trans _ _ left right => exact left.trans right

theorem patch_exact (weight : Row → Key → Int) (before after : List Row)
    (d : Delta Row) (coverage : Covers before after d) :
    patch weight (derive weight before) d = derive weight after := by
  obtain ⟨shared, transient, old, new⟩ := coverage
  funext k
  have a := perm_derive weight k old
  have b := perm_derive weight k new
  simp only [patch, derive, List.map_append, List.sum_append] at a b ⊢
  omega

/-- After an accepted quiet update, the next edit uses the new dependencies.
The intermediate query result need not distinguish the two seeds. -/
theorem continue_exact (weight : Row → Key → Int) (a b c : List Row)
    (first second : Delta Row) (ab : Covers a b first) (bc : Covers b c second) :
    patch weight (patch weight (derive weight a) first) second = derive weight c := by
  rw [patch_exact weight a b first ab, patch_exact weight b c second bc]

def affected (weight : Row → Key → Int) (group : Key → Group) (d : Delta Row) (g : Group) :=
  ∃ k, group k = g ∧ derive weight d.added k ≠ derive weight d.removed k

/-- Each group observes only its own inputs.
Comparing the affected groups therefore suffices even for nonlinear extrema. -/
theorem quiet_exact (weight : Row → Key → Int) (group : Key → Group)
    (observe : Group → Bag Key → Answer)
    (locality : ∀ (g : Group) (x y : Bag Key), (∀ k, group k = g → x k = y k) → observe g x = observe g y)
    (before after : List Row) (d : Delta Row) (coverage : Covers before after d)
    (quiet : ∀ g, affected weight group d g →
      observe g (patch weight (derive weight before) d) = observe g (derive weight before)) :
    (fun g => observe g (derive weight after)) = (fun g => observe g (derive weight before)) := by
  rw [← patch_exact weight before after d coverage]
  funext g
  by_cases hit : affected weight group d g
  · exact quiet g hit
  · apply locality
    intro k member
    have same : derive weight d.added k = derive weight d.removed k := by
      by_contra changed
      exact hit ⟨k, member, changed⟩
    simp [patch, same]

theorem rollback (weight : Row → Key → Int) (seed : Bag Key) (d : Delta Row) :
    patch weight (patch weight seed d) ⟨d.added, d.removed⟩ = seed := by
  funext k
  simp only [patch]
  omega

/-- No empty payload can establish that no interval was lost.
The same initial count and received suffix suit both histories. -/
theorem lost_retraction :
    let weight := fun (_ : Unit) (_ : Unit) => (1 : Int)
    let seed := derive weight [()]
    patch weight seed ⟨[], []⟩ () = 1 ∧
    patch weight seed ⟨[()], []⟩ () = 0 ∧
    derive weight ([] : List Unit) () = 0 := by
  decide

theorem no_payload_only_repair (repair : Int → List Unit → Int) :
    ¬ (repair 1 [] = derive (fun (_ : Unit) (_ : Unit) => 1) [()] () ∧
       repair 1 [] = derive (fun (_ : Unit) (_ : Unit) => 1) [] ()) := by
  intro h
  have mismatch := h.1.symm.trans h.2
  simpa [derive] using mismatch

end RTDB.Read.Maintenance
