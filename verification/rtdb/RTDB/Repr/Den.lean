import RTDB.Repr.Events

namespace RTDB.Repr

structure Den (Image : Type) where
  erases : Event Image → Prop
  writes : Int → Event Image → Prop

def Den.join (left right : Den Image) : Den Image :=
  ⟨fun event => left.erases event ∨ right.erases event,
    fun valid event => left.writes valid event ∨ right.writes valid event⟩

theorem Den.join_assoc (first second third : Den Image) :
    (first.join second).join third = first.join (second.join third) := by
  unfold join
  congr
  · funext event
    exact propext or_assoc
  · funext valid event
    exact propext or_assoc

theorem Den.join_comm (left right : Den Image) : left.join right = right.join left := by
  unfold join
  congr
  · funext event
    exact propext or_comm
  · funext valid event
    exact propext or_comm

def den (pieces : List (Piece Image)) : Den Image :=
  ⟨fun event => event.op.isErase = true ∧ ∃ piece ∈ pieces, piece.event = event,
    fun valid event => event.op.isErase = false ∧
      ∃ piece ∈ pieces, piece.event = event ∧ piece.span.contains valid⟩

theorem empty_den_join (denotation : Den Image) : (den []).join denotation = denotation := by
  cases denotation
  simp [Den.join, den]

theorem den_perm {left right : List (Piece Image)} (permuted : left.Perm right) :
    den left = den right := by
  unfold den
  congr
  · funext event
    apply propext
    simp only [permuted.mem_iff]
  · funext valid event
    apply propext
    simp only [permuted.mem_iff]

theorem den_add (left right : List (Piece Image)) : den (left ++ right) = (den left).join (den right) := by
  unfold den Den.join
  congr
  · funext event
    apply propext
    simp only [List.mem_append]
    constructor
    · rintro ⟨erase, piece, member | member, rfl⟩
      · exact Or.inl ⟨erase, piece, member, rfl⟩
      · exact Or.inr ⟨erase, piece, member, rfl⟩
    · rintro (⟨erase, piece, member, rfl⟩ | ⟨erase, piece, member, rfl⟩)
      · exact ⟨erase, piece, Or.inl member, rfl⟩
      · exact ⟨erase, piece, Or.inr member, rfl⟩
  · funext valid event
    apply propext
    simp only [List.mem_append]
    constructor
    · rintro ⟨write, piece, member | member, rfl, covers⟩
      · exact Or.inl ⟨write, piece, member, rfl, covers⟩
      · exact Or.inr ⟨write, piece, member, rfl, covers⟩
    · rintro (⟨write, piece, member, rfl, covers⟩ | ⟨write, piece, member, rfl, covers⟩)
      · exact ⟨write, piece, Or.inl member, rfl, covers⟩
      · exact ⟨write, piece, Or.inr member, rfl, covers⟩

def Masked (d : Den Image) (seen : Nat) (event : Event Image) : Prop :=
  ∃ erase, d.erases erase ∧ erase.iid = event.iid ∧ erase.pos ≤ seen ∧
    event.prec.before erase.prec ∧ erase.op.erasesAt event.prec.system = true

def Candidate (d : Den Image) (cut seen : Nat) (iid : Nat) (valid : Int) (event : Event Image) : Prop :=
  event.iid = iid ∧ event.pos ≤ cut ∧ d.writes valid event ∧ ¬ Masked d seen event

def Winner (d : Den Image) (cut seen : Nat) (iid : Nat) (valid : Int) (event : Event Image) : Prop :=
  Candidate d cut seen iid valid event ∧
    ∀ other, Candidate d cut seen iid valid other → ¬ event.prec.before other.prec

theorem Masked.downward {d : Den Image} {seen : Nat} {left right : Event Image}
    (same : left.iid = right.iid) (earlier : left.prec.before right.prec)
    (masked : Masked d seen right) : Masked d seen left := by
  obtain ⟨erase, present, key, observed, beforeErase, applies⟩ := masked
  have oldSystem : left.prec.system ≤ right.prec.system := by
    unfold Prec.before at earlier
    omega
  exact ⟨erase, present, key.trans same.symm, observed, Prec.before_trans earlier beforeErase,
    erase.op.erasesAt_downward oldSystem applies⟩

def maskBefore (erase : Event Image) (pieces : List (Piece Image)) : List (Piece Image) :=
  pieces.filter fun piece =>
    decide (piece.event.op.isErase = true ∨
      ¬ (piece.event.iid = erase.iid ∧ piece.event.prec.before erase.prec ∧
        erase.op.erasesAt piece.event.prec.system = true))

def Erases (marker event : Event Image) : Prop :=
  marker.iid = event.iid ∧ event.prec.before marker.prec ∧ marker.op.erasesAt event.prec.system = true

instance (marker event : Event Image) : Decidable (Erases marker event) := by
  unfold Erases
  infer_instance

def maskBeforeAll (markers : List (Event Image)) (pieces : List (Piece Image)) : List (Piece Image) :=
  pieces.filter fun piece => piece.event.op.isErase || markers.all (fun marker => decide (¬ Erases marker piece.event))

theorem mask_membership (markers : List (Event Image)) (pieces : List (Piece Image)) (piece : Piece Image) :
    piece ∈ maskBeforeAll markers pieces ↔
      piece ∈ pieces ∧ (piece.event.op.isErase = true ∨ ∀ marker ∈ markers, ¬ Erases marker piece.event) := by
  simp only [maskBeforeAll, List.mem_filter, Bool.or_eq_true, List.all_eq_true, decide_eq_true_eq]

theorem full_mask_keeps_markers (markers : List (Event Image)) (pieces : List (Piece Image))
    (event : Event Image) :
    (den (maskBeforeAll markers pieces)).erases event ↔ (den pieces).erases event := by
  simp only [den, mask_membership]
  constructor
  · rintro ⟨marker, piece, ⟨present, _⟩, same⟩
    exact ⟨marker, piece, present, same⟩
  · rintro ⟨marker, piece, present, rfl⟩
    exact ⟨marker, piece, ⟨present, Or.inl marker⟩, rfl⟩

theorem full_mask_keeps_candidates (context : Den Image) (markers : List (Event Image))
    (pieces : List (Piece Image))
    (known : ∀ erase ∈ markers, (context.join (den pieces)).erases erase ∧
      (erase.iid = iid → erase.pos ≤ seen)) :
    Candidate (context.join (den (maskBeforeAll markers pieces))) cut seen iid valid event ↔
      Candidate (context.join (den pieces)) cut seen iid valid event := by
  have masks : Masked (context.join (den (maskBeforeAll markers pieces))) seen event ↔
      Masked (context.join (den pieces)) seen event := by
    simp only [Masked, Den.join, full_mask_keeps_markers]
  simp only [Candidate]
  rw [masks]
  simp only [Den.join, den, mask_membership]
  constructor
  · rintro ⟨key, visible, fromContext | ⟨write, piece, ⟨present, _⟩, same, covers⟩, clear⟩
    · exact ⟨key, visible, Or.inl fromContext, clear⟩
    · exact ⟨key, visible, Or.inr ⟨write, piece, present, same, covers⟩, clear⟩
  · rintro ⟨key, visible, fromContext | ⟨write, piece, present, rfl, covers⟩, clear⟩
    · exact ⟨key, visible, Or.inl fromContext, clear⟩
    · refine ⟨key, visible, Or.inr ⟨write, piece, ⟨present, Or.inr ?_⟩, rfl, covers⟩, clear⟩
      rintro erase member ⟨same, earlier, applies⟩
      exact clear ⟨erase, (known erase member).1, same, (known erase member).2 (same.trans key), earlier, applies⟩

theorem erase_frontier_survives_mask (pieces : List (Piece Image)) (erase event : Event Image) :
    (den (maskBefore erase pieces)).erases event ↔ (den pieces).erases event := by
  simp only [den, maskBefore, List.mem_filter, decide_eq_true_eq]
  constructor
  · rintro ⟨marker, piece, ⟨held, _⟩, same⟩
    exact ⟨marker, piece, held, same⟩
  · rintro ⟨marker, piece, held, rfl⟩
    exact ⟨marker, piece, ⟨held, Or.inl marker⟩, rfl⟩

theorem masked_candidates_equal (pieces : List (Piece Image)) (erase : Event Image)
    (marker : (den pieces).erases erase) (visibleErase : erase.pos ≤ seen) :
    Candidate (den (maskBefore erase pieces)) cut seen iid valid event ↔
      Candidate (den pieces) cut seen iid valid event := by
  have masked : Masked (den (maskBefore erase pieces)) seen event ↔ Masked (den pieces) seen event := by
    simp only [Masked, erase_frontier_survives_mask]
  unfold Candidate
  rw [masked]
  simp only [den, maskBefore, List.mem_filter, decide_eq_true_eq]
  constructor
  · rintro ⟨keyMatch, visible, ⟨write, piece, ⟨held, _⟩, same, covers⟩, unmasked⟩
    exact ⟨keyMatch, visible, ⟨write, piece, held, same, covers⟩, unmasked⟩
  · rintro ⟨keyMatch, visible, ⟨write, piece, held, rfl, covers⟩, unmasked⟩
    refine ⟨keyMatch, visible, ⟨write, piece, ⟨held, Or.inr ?_⟩, rfl, covers⟩, unmasked⟩
    rintro ⟨same, older, applies⟩
    exact unmasked ⟨erase, marker, same.symm, visibleErase, older, applies⟩

theorem masked_drop (pieces : List (Piece Image)) (erase : Event Image)
    (marker : (den pieces).erases erase) (visibleErase : erase.pos ≤ seen) :
    Winner (den (maskBefore erase pieces)) cut seen iid valid event ↔
      Winner (den pieces) cut seen iid valid event := by
  simp only [Winner, masked_candidates_equal pieces erase marker visibleErase]

theorem drop_invisible (before after : Den Image) (cut seen iid : Nat) (valid : Int)
    (subset : ∀ event, Candidate after cut seen iid valid event →
      Candidate before cut seen iid valid event)
    (shadowed : ∀ event, Candidate before cut seen iid valid event →
      ¬ Candidate after cut seen iid valid event →
      ∃ successor, Candidate after cut seen iid valid successor ∧ event.prec.before successor.prec) :
    ∀ event, Winner before cut seen iid valid event ↔ Winner after cut seen iid valid event := by
  intro event
  constructor
  · intro prior
    constructor
    · apply Classical.byContradiction
      intro noLongerPresent
      obtain ⟨successor, present, higher⟩ := shadowed event prior.1 noLongerPresent
      exact prior.2 successor (subset successor present) higher
    · intro other present
      exact prior.2 other (subset other present)
  · intro next
    refine ⟨subset event next.1, ?_⟩
    intro other present higher
    by_cases stillPresent : Candidate after cut seen iid valid other
    · exact next.2 other stillPresent higher
    · obtain ⟨successor, present, afterOther⟩ := shadowed other present stillPresent
      exact next.2 successor present (Prec.before_trans higher afterOther)

theorem drop_invisible_in_context (before after context : Den Image) (cut seen iid : Nat) (valid : Int)
    (sameErases : before.erases = after.erases)
    (subset : ∀ event, after.writes valid event → before.writes valid event)
    (shadowed : ∀ event, event.iid = iid → event.pos ≤ cut → before.writes valid event →
      ¬ after.writes valid event → ∃ successor, successor.iid = iid ∧ successor.pos ≤ cut ∧
        after.writes valid successor ∧ event.prec.before successor.prec) :
    ∀ event, Winner (context.join before) cut seen iid valid event ↔
      Winner (context.join after) cut seen iid valid event := by
  have sameMask (event : Event Image) : Masked (context.join before) seen event ↔
      Masked (context.join after) seen event := by
    simp only [Masked, Den.join, sameErases]
  apply drop_invisible
  · rintro event ⟨key, visible, contextWrite | afterWrite, unmasked⟩
    · exact ⟨key, visible, Or.inl contextWrite, fun masked => unmasked ((sameMask event).mp masked)⟩
    · exact ⟨key, visible, Or.inr (subset event afterWrite),
        fun masked => unmasked ((sameMask event).mp masked)⟩
  · rintro event ⟨key, visible, contextWrite | priorWrite, unmasked⟩ removed
    · exact False.elim (removed
        ⟨key, visible, Or.inl contextWrite, fun masked => unmasked ((sameMask event).mpr masked)⟩)
    · have removedWrite : ¬ after.writes valid event := fun kept => removed
        ⟨key, visible, Or.inr kept, fun masked => unmasked ((sameMask event).mpr masked)⟩
      obtain ⟨successor, sameKey, beforeCut, present, higher⟩ := shadowed event key visible priorWrite removedWrite
      refine ⟨successor, ⟨sameKey, beforeCut, Or.inr present, ?_⟩, higher⟩
      intro masked
      exact unmasked ((sameMask event).mpr (masked.downward (key.trans sameKey.symm) higher))

#print axioms drop_invisible
#print axioms drop_invisible_in_context
#print axioms Masked.downward
#print axioms den_add
#print axioms den_perm
#print axioms empty_den_join
#print axioms Den.join_assoc
#print axioms Den.join_comm
#print axioms erase_frontier_survives_mask
#print axioms masked_candidates_equal
#print axioms masked_drop
#print axioms mask_membership
#print axioms full_mask_keeps_markers
#print axioms full_mask_keeps_candidates

end RTDB.Repr
