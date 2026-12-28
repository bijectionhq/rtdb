import RTDB.Link.Generated
import RTDB.Read.DatedFile
import RTDB.Read.CatalogHistory
import RTDB.Read.FileReach

namespace RTDB.Link.dated_file

theorem link_can_prune (bypass complete : Bool) :
    RTDB.Link.dated_file.can_prune bypass complete ↔ RTDB.Read.FileReach.CanPrune bypass complete := by
  cases bypass <;> cases complete <;> simp [RTDB.Link.dated_file.can_prune, RTDB.Read.FileReach.CanPrune]

/-- `reach_step::meets`, the contract of `may_show`, is `FileReach.meets`. -/
theorem link_meets (validFrom validTo startFrom date lo hi since till : Int) :
    RTDB.Link.dated_file.meets validFrom validTo startFrom date lo hi since till ↔
      RTDB.Read.FileReach.meets validFrom validTo startFrom date lo hi since till := by
  simp only [RTDB.Link.dated_file.meets, RTDB.Read.FileReach.meets, and_assoc]

/-- `reach_step::supersedes`, the contract of `may_supersede`, is `FileReach.Supersedes`. -/
theorem link_supersedes (newest oldest : Int) (stale : Bool) :
    RTDB.Link.dated_file.supersedes newest oldest stale ↔ RTDB.Read.FileReach.Supersedes newest oldest stale := by
  rfl

/-- `dated_file::holds`, the contract of `may_hold`, is `DatedFile.MayHold`. -/
theorem link_holds (date : Option Int) (floor : Int) :
    RTDB.Link.dated_file.holds date floor ↔ RTDB.Read.DatedFile.MayHold date floor := by
  cases date <;> simp [RTDB.Link.dated_file.holds, RTDB.Read.DatedFile.MayHold]

/-- `dated_file::last_end` is `DatedFile.Cell.lastEnd`. -/
theorem link_last_end (c : RTDB.Read.DatedFile.Cell) :
    RTDB.Link.dated_file.last_end c.hi c.closed = c.lastEnd := by
  unfold RTDB.Link.dated_file.last_end RTDB.Read.DatedFile.Cell.lastEnd
  split <;> omega

/-- `select_step::chosen_of`, which the contract of `select` states of its pages, is `CatalogHistory.Chosen`. -/
theorem link_chosen_of {P : Type} [Nonempty P] (all out : List P) (shows mayMatch : P → Bool) (starts newest : P → Int)
    (erases : P → Bool) (till oldest : Int) (stale : Bool) :
    RTDB.Link.dated_file.chosen_of all out shows mayMatch starts newest erases till oldest stale ↔
      RTDB.Read.CatalogHistory.Chosen all out (fun p => shows p = true) (fun p => mayMatch p = true) starts newest
        (fun p => erases p = true) till oldest stale := by
  unfold RTDB.Link.dated_file.chosen_of
  constructor
  · rintro ⟨sub, least, decides, fresh, erasing⟩
    refine ⟨?_, ?_, ?_, ?_, ?_⟩
    · intro f fm
      obtain ⟨i, inside, rfl⟩ := exists_seqIndex fm
      exact sub i inside
    · intro m mm shown matching
      obtain ⟨i, inside, rfl⟩ := exists_seqIndex mm
      exact least i ⟨⟨inside, shown⟩, matching⟩
    · intro f fm shown why
      obtain ⟨i, inside, rfl⟩ := exists_seqIndex fm
      exact decides i ⟨⟨inside, shown⟩, why.imp id (link_supersedes _ _ _).mpr⟩
    · intro current f fm
      obtain ⟨i, inside, rfl⟩ := exists_seqIndex fm
      exact fresh current i inside
    · intro any f fm marks late
      obtain ⟨i, inside, rfl⟩ := exists_seqIndex fm
      have filled : 0 < out.length := List.length_pos_iff.mpr any
      exact erasing (by omega) i ⟨⟨inside, marks⟩, late⟩
  · intro chosen
    refine ⟨?_, ?_, ?_, ?_, ?_⟩
    · intro i inside
      exact chosen.sub _ (seqIndex_mem inside)
    · rintro i ⟨⟨inside, shown⟩, matching⟩
      exact chosen.least _ (seqIndex_mem inside) shown matching
    · rintro i ⟨⟨inside, shown⟩, why⟩
      exact chosen.decides _ (seqIndex_mem inside) shown (why.imp id (link_supersedes _ _ _).mp)
    · intro current i inside
      exact chosen.fresh current _ (seqIndex_mem inside)
    · rintro filled i ⟨⟨inside, marks⟩, late⟩
      have any : 0 < out.length := by omega
      exact chosen.erasing (List.length_pos_iff.mp any) _ (seqIndex_mem inside) marks late

/-- `file_choice::kept_of`, the contract of `kept`, is `CatalogHistory.Kept`. -/
theorem link_kept_of {F : Type} [Nonempty F] (files out : List F) (needs : F → Bool) :
    RTDB.Link.dated_file.kept_of files out needs ↔
      RTDB.Read.CatalogHistory.Kept files out (fun f => needs f = true) := by
  unfold RTDB.Link.dated_file.kept_of
  constructor
  · rintro ⟨sub, opens⟩
    refine ⟨?_, ?_⟩
    · intro f fm
      obtain ⟨i, inside, rfl⟩ := exists_seqIndex fm
      exact sub i inside
    · intro f fm need
      obtain ⟨i, inside, rfl⟩ := exists_seqIndex fm
      exact opens i ⟨inside, need⟩
  · intro kept
    refine ⟨?_, ?_⟩
    · intro i inside
      exact kept.sub _ (seqIndex_mem inside)
    · rintro i ⟨inside, need⟩
      exact kept.opens _ (seqIndex_mem inside) need

#print axioms link_chosen_of
#print axioms link_kept_of
#print axioms link_meets
#print axioms link_supersedes
#print axioms link_holds
#print axioms link_last_end

end RTDB.Link.dated_file
