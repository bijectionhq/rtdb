set_option autoImplicit false

/-!
See spec/erasure.allium.

What a masking mark says of an erase ledger, as `rust/crates/erase-ledger/src/masking_mark/decision.rs` decides it. A
descendant learns of an erase from the ledger alone, and of the ledger only the entries through the mark.

* `raised_covers`: a mark that moves only when it had reached the erase before keeps an entry for every erase through it.
* `told_is_read`: so an erase that may be reported is among the entries a reader takes.
* `read_is_erase`: and each entry a reader takes is an erase of the log, whatever is stored above the mark.
* `skipped_erase`, `unmarked_report`, `unread_mark`: one separating history for each guard.

The premises are named where they are used. `entered` says that an entry is stored before its keys are published
(`publish_entry_keys` opens it). `before` says that `after` is the newest erase below the one raised, or that the state
was opened from a root, over which every erase had its entry. `exact` says that a reader's listing is the ledger: it is
strongly consistent and is read after the mark.
-/

namespace RTDB.System.Compose.EraseMark

/-- Lean form of `reaches`. -/
def reachesTo (mark : Option Nat) (at_ : Nat) : Bool :=
  match mark with
  | some m => decide (at_ ≤ m)
  | none => false

/-- Lean form of `passes`. -/
def mayPass (mark after : Option Nat) : Bool :=
  match after with
  | some a => reachesTo mark a
  | none => true

/-- Lean form of `tells`. -/
def mayTell (mark owed : Option Nat) (at_ : Nat) : Bool :=
  reachesTo mark at_ || match owed with
    | some o => decide (o < at_)
    | none => true

/-- `erased` are the positions of the log's erases that owe an entry, `stored` those of the ledger's entries. -/
structure Ledger where
  erased : Nat → Prop
  stored : Nat → Prop
  mark : Option Nat

/-- Every erase that the mark reached has its entry. -/
def Ledger.Covered (l : Ledger) : Prop := ∀ e, l.erased e → reachesTo l.mark e = true → l.stored e

/-- A reader takes the entries through the mark. -/
def Ledger.Reads (l : Ledger) (e : Nat) : Prop := l.stored e ∧ reachesTo l.mark e = true

theorem reaches_iff {mark : Option Nat} {at_ : Nat} :
    reachesTo mark at_ = true ↔ ∃ m, mark = some m ∧ at_ ≤ m := by
  cases mark with
  | none =>
    constructor
    · intro h
      simp [reachesTo] at h
    · rintro ⟨_, same, _⟩
      cases same
  | some m =>
    constructor
    · intro h
      exact ⟨m, rfl, of_decide_eq_true h⟩
    · rintro ⟨n, same, below⟩
      cases same
      exact decide_eq_true below

theorem raised_covers {l : Ledger} {after : Option Nat} {to : Nat} (covered : l.Covered)
    (entered : l.stored to)
    (before : ∀ e, l.erased e → e < to → l.stored e ∨ ∃ a, after = some a ∧ e ≤ a)
    (may : mayPass l.mark after = true) :
    ({ l with mark := some to } : Ledger).Covered := by
  intro e erased reached
  obtain ⟨m, same, below⟩ := reaches_iff.mp reached
  have moved : some to = some m := same
  cases moved
  rcases Nat.lt_or_eq_of_le below with less | same
  · rcases before e erased less with stored | ⟨a, known, under⟩
    · exact stored
    · subst known
      have mark : reachesTo l.mark a = true := may
      obtain ⟨m, is_, high⟩ := reaches_iff.mp mark
      exact covered e erased (reaches_iff.mpr ⟨m, is_, Nat.le_trans under high⟩)
  · rw [same]
    exact entered

/-- **An erase that may be reported is read by every descendant.** `newest` says that no erase owing an entry is above
`owed`, and that without one none owes any. -/
theorem told_is_read {l : Ledger} {owed : Option Nat} {e : Nat} (covered : l.Covered) (erased : l.erased e)
    (newest : ∃ o, owed = some o ∧ e ≤ o) (may : mayTell l.mark owed e = true) : l.Reads e := by
  obtain ⟨o, same, below⟩ := newest
  subst same
  rcases Bool.or_eq_true_iff.mp may with reached | past
  · exact ⟨covered e erased reached, reached⟩
  · exact absurd (of_decide_eq_true past) (Nat.not_lt_of_le below)

/-- **Every erase at or below a published root is read by every descendant.** `folded`: an erase at or below the root was
folded by the state that asks, so it is not above `owed`, or it lies at or below the image from which that state was
opened. For such an erase this theorem spoke when that image was published. -/
theorem root_is_told {l : Ledger} {owed : Option Nat} {through : Nat} (covered : l.Covered)
    (folded : ∀ e, l.erased e → e ≤ through → l.Reads e ∨ ∃ o, owed = some o ∧ e ≤ o)
    (may : mayPass l.mark owed = true) : ∀ e, l.erased e → e ≤ through → l.Reads e := by
  intro e erased below
  rcases folded e erased below with read | ⟨o, known, under⟩
  · exact read
  · subst known
    have mark : reachesTo l.mark o = true := may
    obtain ⟨m, is_, high⟩ := reaches_iff.mp mark
    have reached : reachesTo l.mark e = true := reaches_iff.mpr ⟨m, is_, Nat.le_trans under high⟩
    exact ⟨covered e erased reached, reached⟩

/-- What a listing gives a reader that holds the mark: `counted` takes the positions through it. -/
theorem listed_is_read {l : Ledger} {positions : List Nat} {m e : Nat} (mark : l.mark = some m)
    (exact_ : ∀ p, p ∈ positions ↔ l.stored p) :
    e ∈ positions.filter (fun p => decide (p ≤ m)) ↔ l.Reads e := by
  constructor
  · intro member
    obtain ⟨inside, below⟩ := List.mem_filter.mp member
    exact ⟨(exact_ e).mp inside, reaches_iff.mpr ⟨m, mark, of_decide_eq_true below⟩⟩
  · rintro ⟨stored, reached⟩
    obtain ⟨n, same, below⟩ := reaches_iff.mp reached
    have equal : m = n := Option.some.inj (mark.symm.trans same)
    subst equal
    exact List.mem_filter.mpr ⟨(exact_ e).mpr stored, decide_eq_true below⟩

/-- **An entry that a reader takes is an erase of the log.** `end_` is the end of the log that a quorum stored. `own`:
an entry was written for a record that its writer folded, so it is an erase of the log unless a declared loss dropped its
record, which then lay above that end. `placed`: the mark was raised only to a record at or below the end. -/
theorem read_is_erase {l : Ledger} {e end_ : Nat} (own : ∀ p, l.stored p → l.erased p ∨ end_ < p)
    (placed : ∀ m, l.mark = some m → m ≤ end_) (read : l.Reads e) : l.erased e ∧ e ≤ end_ := by
  obtain ⟨stored, reached⟩ := read
  obtain ⟨m, same, below⟩ := reaches_iff.mp reached
  have low : e ≤ end_ := Nat.le_trans below (placed m same)
  exact ⟨(own e stored).resolve_right (Nat.not_lt_of_le low), low⟩

/-! ## One history for each guard -/

/-- The erases at five and seven committed. The ledger has the entry of seven, and that of five was never written. -/
def hole (mark : Option Nat) : Ledger := ⟨fun e => e = 5 ∨ e = 7, fun e => e = 7, mark⟩

/-- The mark at three may not move to seven over the erase at five. If it did, a reader would miss an erase through its
mark. -/
theorem skipped_erase :
    mayPass (some 3) (some 5) = false ∧ mayPass (some 3) none = true ∧
      (hole (some 3)).Covered ∧ ¬ (hole (some 7)).Covered := by
  refine ⟨by decide, by decide, ?_, fun covered => ?_⟩
  · intro e erased reached
    have low : e ≤ 3 := of_decide_eq_true reached
    rcases erased with same | same
    · rw [same] at low
      exact absurd low (by decide)
    · exact same
  · have stored : (5 : Nat) = 7 := covered 5 (Or.inl rfl) (by decide)
    exact absurd stored (by decide)

/-- The entry of the erase at five is stored and the mark is not raised. A status that reported the erase now would
report one that no reader takes. -/
theorem unmarked_report :
    mayTell none (some 5) 5 = false ∧ ¬ (⟨fun e => e = 5, fun e => e = 5, none⟩ : Ledger).Reads 5 :=
  ⟨by decide, fun read => absurd read.2 (by decide)⟩

/-- The erase at five committed and its mark is not raised. A root at nine may not be published. The rule of a status would
let it pass. The state opened from that root folded no erase, so it owes none, and it would report the erase at five, which
no reader takes. -/
theorem unmarked_root :
    mayPass none (some 5) = false ∧ mayTell none (some 5) 9 = true ∧ mayTell none none 5 = true ∧
      ¬ (⟨fun e => e = 5, fun e => e = 5, none⟩ : Ledger).Reads 5 :=
  ⟨by decide, by decide, by decide, fun read => absurd read.2 (by decide)⟩

/-- The erase at five committed. The entry at seven was stored for a record that a declared loss dropped. -/
def stray : Ledger := ⟨fun e => e = 5, fun e => e = 5 ∨ e = 7, some 5⟩

/-- A reader that took all entries would hide rows for the erase at seven. Through the mark it takes none above five. -/
theorem unread_mark : stray.stored 7 ∧ ¬ stray.erased 7 ∧ ¬ stray.Reads 7 ∧ stray.Reads 5 := by
  refine ⟨Or.inr rfl, fun same => ?_, fun read => absurd read.2 (by decide), Or.inl rfl, by decide⟩
  have wrong : (7 : Nat) = 5 := same
  exact absurd wrong (by decide)

#print axioms raised_covers
#print axioms told_is_read
#print axioms root_is_told
#print axioms read_is_erase

end RTDB.System.Compose.EraseMark
