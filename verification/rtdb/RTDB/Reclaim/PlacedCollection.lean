import Std

/-!
**No shipped code makes these decisions.** The placed reclaim register is deleted, and with it the answer `Unknown`. Removal is now
`decide_object_removal` in `reclaim/src/removal.rs` (`RTDB.Reclaim.Kernel.decideRemoval`). The code named below is gone.

Placed collection evidence (`erasure/src/passes/collection.rs` `collection_evidence` and
`CollectionEvidence::permits_removal`, over `reclaim/src/collection/placed.rs` `PlacedHistory::collection`
and `PlacedHistory::names_object`).

A collection pass reads the placed reclaim register at one revision. It removes an object only when the
database's disposal is recorded, or when the register certifies the newest root's own catalog anchor, the
exact intake cut being collected and one replica frame for every position after the anchor through that
cut, and no such frame names the object. Any other register state is unknown coverage: it removes nothing
and only reports the bytes it holds.
-/

namespace RTDB.Reclaim.PlacedCollection

open Classical

variable {Key Digest : Type}

/-- `PlacedHistory` at one register revision, as `collection` and `names_object` read it. -/
structure History (Key Digest : Type) where
  prefixThrough : Nat
  frames : Nat → Option (List Key)
  catalogs : Nat → Option Digest
  sourceAt : Nat → Bool
  disposed : Bool

/-- `covers_replica`: the anchor is at or above the folded prefix and every later position through the cut
has its frame. The source counts the frames in `after + 1..=through` against `through - after`; map keys
are distinct, so the count is full exactly when every position has a frame. -/
def coversReplica (h : History Key Digest) (after through : Nat) : Prop :=
  h.prefixThrough ≤ after ∧ after ≤ through ∧ ∀ p, after < p → p ≤ through → (h.frames p).isSome = true

/-- `collection(..) == Coverage::Known` at the newest root's `(through, digest)` anchor. -/
def collectionKnown (h : History Key Digest) (anchor : Nat × Digest) (through : Nat) : Prop :=
  h.catalogs anchor.1 = some anchor.2 ∧ h.sourceAt through = true ∧ coversReplica h anchor.1 through

/-- `names_object`. -/
abbrev namesObject (h : History Key Digest) (after through : Nat) (key : Key) : Prop :=
  after < through ∧ ∃ p objects, after < p ∧ p ≤ through ∧ h.frames p = some objects ∧ key ∈ objects

/-- `RemovalDecision`. -/
inductive Decision (Key Digest : Type) where
  | unknown
  | live (history : History Key Digest) (after through : Nat)
  | disposed

noncomputable def liveDecision (h : History Key Digest) :
    Option Nat → Option (Nat × Digest) → Decision Key Digest
  | some through, some anchor => if collectionKnown h anchor through then .live h anchor.1 through else .unknown
  | _, _ => .unknown

/-- `collection_evidence(db, through)` with the register's history and the newest root's anchor. -/
noncomputable def decision :
    Option (History Key Digest) → Option Nat → Option (Nat × Digest) → Decision Key Digest
  | none, _, _ => .unknown
  | some h, through, anchor => if h.disposed = true then .disposed else liveDecision h through anchor

/-- `permits_removal`. -/
def permits : Decision Key Digest → Key → Prop
  | .disposed, _ => True
  | .live h after through, key => ¬ namesObject h after through key
  | .unknown, _ => False

theorem unknown_coverage_never_permits_removal (key : Key) :
    ¬ permits (Decision.unknown : Decision Key Digest) key :=
  fun permitted => permitted

theorem decision_of_live {h : History Key Digest} {through : Option Nat} {anchor : Option (Nat × Digest)}
    (live : ¬ h.disposed = true) : decision (some h) through anchor = liveDecision h through anchor :=
  ite_eq_right live

/-- Every removal a pass performs is either of a recorded disposal, or certified by known coverage at the
newest root's exact anchor and missed by every replica frame after it. -/
theorem a_permitted_removal_is_disposed_or_known {history : Option (History Key Digest)}
    {through : Option Nat} {anchor : Option (Nat × Digest)} {key : Key}
    (permitted : permits (decision history through anchor) key) :
    (∃ h, history = some h ∧ h.disposed = true) ∨
      (∃ h cut root, history = some h ∧ h.disposed = false ∧ through = some cut ∧ anchor = some root ∧
        collectionKnown h root cut ∧ ¬ namesObject h root.1 cut key) := by
  cases history with
  | none => exact False.elim permitted
  | some h =>
    by_cases disposed : h.disposed = true
    · exact Or.inl ⟨h, rfl, disposed⟩
    · have live : permits (liveDecision h through anchor) key := by
        rw [← decision_of_live disposed]
        exact permitted
      cases through with
      | none => exact False.elim live
      | some cut =>
        cases anchor with
        | none => exact False.elim live
        | some root =>
          by_cases known : collectionKnown h root cut
          · have same : liveDecision h (some cut) (some root) = .live h root.1 cut := ite_eq_left known
            rw [same] at live
            exact Or.inr ⟨h, cut, root, rfl, by simpa using disposed, rfl, rfl, known, live⟩
          · have same : liveDecision h (some cut) (some root) = .unknown := ite_eq_right known
            rw [same] at live
            exact False.elim live

/-- Known coverage keeps the anchor's identity: the register holds the root's own digest at its position. -/
theorem known_coverage_keeps_the_root_anchor {h : History Key Digest} {anchor : Nat × Digest} {cut : Nat}
    (known : collectionKnown h anchor cut) : h.catalogs anchor.1 = some anchor.2 :=
  known.1

/-- Known coverage needs intake certified at the exact cut collected, never at an earlier one. -/
theorem known_coverage_needs_intake_at_the_exact_cut {h : History Key Digest} {anchor : Nat × Digest}
    {cut : Nat} (known : collectionKnown h anchor cut) : h.sourceAt cut = true :=
  known.2.1

/-- A live removal misses every certified frame after the anchor through the cut. -/
theorem a_live_removal_misses_every_certified_frame {h : History Key Digest} {after cut : Nat} {key : Key}
    (missed : ¬ namesObject h after cut key) :
    ∀ p objects, after < p → p ≤ cut → h.frames p = some objects → key ∉ objects := by
  intro p objects later within framed named
  exact missed ⟨Nat.lt_of_lt_of_le later within, p, objects, later, within, framed, named⟩

/-- Known coverage leaves no position after the anchor without its frame, so no unseen frame can name the key. -/
theorem known_coverage_has_every_frame {h : History Key Digest} {anchor : Nat × Digest} {cut : Nat}
    (known : collectionKnown h anchor cut) :
    ∀ p, anchor.1 < p → p ≤ cut → ∃ objects, h.frames p = some objects := by
  intro p later within
  have present := known.2.2.2.2 p later within
  cases framed : h.frames p with
  | none => simp [framed] at present
  | some objects => exact ⟨objects, rfl⟩

/-- The mutation the shell rejects: the unknown branch permits removal. -/
def permitsUnknownMutant : Decision Key Digest → Key → Prop
  | .unknown, _ => True
  | decided, key => permits decided key

/-- Under the mutant, an undisposed database without known coverage removes an object with no evidence at all,
while the bound `permits_removal` keeps it. -/
theorem the_unknown_branch_mutant_removes_without_evidence (h : History Key Digest) (cut : Nat)
    (root : Nat × Digest) (key : Key) (live : h.disposed = false) (unknown : ¬ collectionKnown h root cut) :
    permitsUnknownMutant (decision (some h) (some cut) (some root)) key ∧
      ¬ permits (decision (some h) (some cut) (some root)) key := by
  have undisposed : ¬ h.disposed = true := by simp [live]
  have same : decision (some h) (some cut) (some root) = .unknown := by
    rw [decision_of_live undisposed]
    exact ite_eq_right unknown
  rw [same]
  exact ⟨True.intro, unknown_coverage_never_permits_removal key⟩

end RTDB.Reclaim.PlacedCollection
