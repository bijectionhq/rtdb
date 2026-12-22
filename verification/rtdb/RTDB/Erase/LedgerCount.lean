import Std

/-!
# A ledger that lost an entry is not read as a short one

A reader takes the entries of an ancestor's erase ledger through its masking mark. The mark counts the entries that the
ledger ever had through it, and the retirement head counts the ones that it retired. So a reader knows how many entries it
has to list, and it opens none to find that one is missing (`erase-ledger/src/masking_mark/decision.rs`, `counted`).

`live` are the marked entries above the retirement frontier and `dead` the retired ones, newest first. A step is one write of
the mark register or of the retirement head. The next mark counts one more, because the entry carries the next number
(`advance_masking_mark`), and a retirement passes only the entry whose number follows the last retired one (`eligible`). A
member's resolution of a family erase is an entry like any other.

`subset` in the theorems says that a listing holds only marked entries: the reader cuts it at the mark and at the frontier,
and an entry is written only for an erase that its writer folded. The position orders the entries and names each once, so a
listing has no duplicate.

* `a_whole_ledger_is_read`: retired entries make no reader refuse.
* `an_admitted_listing_is_whole`: a reader that does not refuse has every marked entry that was not retired.
* `opened_in_order`: entries whose numbers follow one another are as many as the last number says, so a reader that opens
  each one needs no mark for the same answer.
* `the_newest_entry_alone_hides_a_missing_one`: the older rule asked only for the entry at the mark.
* `a_retirement_over_a_gap_hides_it`: a retirement that took the number of the entry it retires would close the gap.
-/

namespace RTDB.Erase.LedgerCount

/-- Lean form of `numbers`. -/
def accounts (entries gone listed : Nat) : Bool := decide (gone + listed = entries)

structure Ledger where
  live : List Nat
  dead : List Nat
  /-- What the masking mark counts. -/
  entries : Nat
  /-- What the retirement head counts. -/
  gone : Nat

inductive Step : Ledger → Ledger → Prop where
  | mark {l : Ledger} (at_ : Nat) : Step l { l with live := at_ :: l.live, entries := l.entries + 1 }
  | retire {l : Ledger} (rest : List Nat) (oldest : Nat) (last : l.live = rest ++ [oldest]) :
      Step l { l with live := rest, dead := oldest :: l.dead, gone := l.gone + 1 }

inductive Run : Ledger → Prop where
  | opened : Run ⟨[], [], 0, 0⟩
  | step {l l' : Ledger} (run : Run l) (step : Step l l') : Run l'

theorem counted {l : Ledger} (run : Run l) : l.gone = l.dead.length ∧ l.gone + l.live.length = l.entries := by
  induction run with
  | opened => exact ⟨rfl, rfl⟩
  | step _ step ih =>
    obtain ⟨gone, all⟩ := ih
    cases step with
    | mark at_ =>
      refine ⟨gone, ?_⟩
      simp only [List.length_cons]
      omega
    | retire rest oldest last =>
      rw [last] at all
      simp only [List.length_append, List.length_cons, List.length_nil] at all
      refine ⟨?_, ?_⟩
      · simp only [List.length_cons]
        omega
      · show _ + 1 + rest.length = _
        omega

/-- **The whole ledger is read**, whatever was retired from it. -/
theorem a_whole_ledger_is_read {l : Ledger} (run : Run l) : accounts l.entries l.gone l.live.length = true :=
  decide_eq_true (counted run).2

/-- A list without duplicates inside another one is shorter when it lacks a member. -/
theorem shorter {listed all : List Nat} (once : listed.Nodup) (subset : ∀ p, p ∈ listed → p ∈ all) {missing : Nat}
    (inside : missing ∈ all) (lacks : missing ∉ listed) : listed.length < all.length := by
  induction listed generalizing all with
  | nil => exact List.length_pos_of_mem inside
  | cons first rest ih =>
    obtain ⟨apart, once⟩ := List.nodup_cons.mp once
    have here : first ∈ all := subset first (List.mem_cons_self ..)
    have other : missing ≠ first := fun same => lacks (same ▸ List.mem_cons_self ..)
    have less : rest.length < (all.erase first).length := by
      refine ih once (fun p member => ?_) ((List.mem_erase_of_ne other).mpr inside)
        (fun member => lacks (List.mem_cons_of_mem _ member))
      have differs : p ≠ first := fun same => apart (same ▸ member)
      exact (List.mem_erase_of_ne differs).mpr (subset p (List.mem_cons_of_mem _ member))
    have erased : (all.erase first).length = all.length - 1 := List.length_erase_of_mem here
    have some_ : 0 < all.length := List.length_pos_of_mem here
    simp only [List.length_cons]
    omega

/-- **A listing that is admitted lacks no marked entry.** So the rows of each erase through the mark stay hidden. -/
theorem an_admitted_listing_is_whole {l : Ledger} (run : Run l) {listed : List Nat} (once : listed.Nodup)
    (subset : ∀ p, p ∈ listed → p ∈ l.live) (admitted : accounts l.entries l.gone listed.length = true) :
    ∀ p, p ∈ l.live → p ∈ listed := by
  intro p inside
  apply Classical.byContradiction
  intro lacks
  have less := shorter once subset inside lacks
  have same : l.gone + listed.length = l.entries := of_decide_eq_true admitted
  have all := (counted run).2
  omega

/-- The number of the last entry when each one follows the entry before, from the last retired one. -/
def follow : Nat → List Nat → Option Nat
  | last, [] => some last
  | last, number :: rest => if number = last + 1 then follow number rest else none

/-- **Entries that are opened in order need no count.** Their last number is the count (`chain_erasures`, `LostMark`). -/
theorem opened_in_order {gone last : Nat} {numbers : List Nat} (followed : follow gone numbers = some last) :
    accounts last gone numbers.length = true := by
  induction numbers generalizing gone with
  | nil =>
    simp only [follow, Option.some.injEq] at followed
    exact decide_eq_true (by simp only [List.length_nil]; omega)
  | cons number rest ih =>
    unfold follow at followed
    split at followed
    · next next_ =>
      have tail : number + rest.length = last := of_decide_eq_true (ih followed)
      exact decide_eq_true (by simp only [List.length_cons]; omega)
    · cases followed

/-! ## One history for each guard -/

/-- The erases at three, five and seven are marked. -/
def three : Ledger := ⟨[7, 5, 3], [], 3, 0⟩

theorem three_runs : Run three :=
  .step (.step (.step .opened (.mark 3)) (.mark 5)) (.mark 7)

/-- **The older rule.** The entry at five is gone and the one at the mark is listed, so a reader took the ledger as whole and
the rows of the erase at five came back. The count refuses it. -/
theorem the_newest_entry_alone_hides_a_missing_one :
    Run three ∧ 5 ∈ three.live ∧ 7 ∈ [7, 3] ∧ 5 ∉ [7, 3] ∧ accounts three.entries three.gone [7, 3].length = false :=
  ⟨three_runs, by decide, by decide, by decide, by decide⟩

/-- The entry at three is gone and the one at five, whose number is two, is retired. A head that took over that number would
make the listing of seven whole again. The head counts what it retired, so the ledger stays refused. -/
theorem a_retirement_over_a_gap_hides_it :
    accounts three.entries 2 [7].length = true ∧ accounts three.entries 1 [7].length = false ∧ follow 0 [2, 3] = none :=
  ⟨by decide, by decide, by decide⟩

#print axioms a_whole_ledger_is_read
#print axioms an_admitted_listing_is_whole
#print axioms opened_in_order
#print axioms the_newest_entry_alone_hides_a_missing_one
#print axioms a_retirement_over_a_gap_hides_it

end RTDB.Erase.LedgerCount
