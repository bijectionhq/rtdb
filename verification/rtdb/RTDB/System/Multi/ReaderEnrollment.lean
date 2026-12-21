import RTDB.System.Multi.LiveProtection

set_option autoImplicit false

namespace RTDB.System.Multi.ReaderEnrollment

open RTDB.Reclaim RTDB.Reclaim.Replacement
open LawfulReclamation (Authorization Eligible heldGraph releasedGraph)
open LiveProtection (vacant entered six seated applied census)

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {R : Type}

private theorem protected_range {s : Reclaim.State} {db : Core.Incarnation}
    (due : ReaderDuty.Due s 1 db 0) :
    ∀ p, 0 < p → p ≤ s.head → s.reach (.pos p) := by
  intro p lo hi
  exact .seed (.inr (.inr ⟨1, ⟨.session db, replayTarget 0⟩, due,
    .inr (.inr ⟨1, p, rfl, rfl, lo, hi⟩)⟩))

theorem enrolled (run : ProducedSuffix.Run R) (db : Core.Incarnation) :
    LawfulReclamation.Authorization run db (census db) := by
  have permission := LawfulReclamation.permit run db
  exact ⟨LiveProtection.observed db, permission, (LiveProtection.continuity db).2.2.2.2,
    LiveProtection.release db, (permission.exactFloor 11).mpr (Nat.le_refl _)⟩

/-- Issue the logical page on the serving database. Its first six records
are already protected at succession, before retaining the new image.
The page is a log view, with no assertion of provider IO or disclosure. -/
theorem scoped_read (run : ProducedSuffix.Run R) :
    let db := run.gates.db
    let journal := SuccessorRun.through15 run.row run.first run.data run.suffix
    let view := Log.Logkeeper.view journal 15 0 (by decide)
    Reclaim.apply (vacant db) none (.retain (.session db) 1 (replayTarget 0)) = .ok (entered db) ∧
    ReaderDuty.Due (entered db) 1 db 0 ∧
    Reclaim.apply (six db) none (.install 2) = .ok (seated db) ∧
    (∀ p : Nat, 0 < p → p ≤ 6 → (six db).reach (.pos p) ∧ (seated db).reach (.pos p)) ∧
    Reclaim.apply (applied db) (some 2) (.retain (.recovery 11) 0 (recoveryRoot ⟨db, 11⟩ 11).target) =
      .ok (census db) ∧
    (census db).database = db ∧ (census db).head = view.head ∧
    (∀ owner prior, ReaderDuty.Due (census db) 1 owner prior → owner = db ∧ prior = 0) ∧
    ∃ page : Log.Page view, page.after = 0 ∧ page.through = 15 ∧
      (∀ p, page.after < p → p ≤ page.through →
        (applied db).reach (.pos p) ∧ (census db).reach (.pos p)) ∧
      page.records = (HistoryA.birthPage run.row).records ++
        [run.first, run.data, run.suffix 9, run.suffix 10, run.suffix 11,
          run.suffix 12, run.suffix 13, run.suffix 14, run.suffix 15] ∧
      Compose.Ledger.Next (some ⟨6, census db⟩) (.update 6 none (.release 1 .released))
        (some ⟨7, releasedGraph db⟩) ∧
      ¬ ReaderDuty.Due (releasedGraph db) 1 db 0 ∧ Eligible run.input (releasedGraph db) 11 := by
  intro db journal view
  obtain ⟨initial, old, moved, advanced, current⟩ := LiveProtection.continuity db
  have auth := enrolled run db
  have head : (census db).head = 15 := by rw [auth.observed] <;> rfl
  have size : view.head = 15 := Log.Logkeeper.view_head (s := journal) 15 0 (by decide)
  refine ⟨LiveProtection.acquire db, initial, LiveProtection.transfer db,
    fun p lo hi => ⟨protected_range old p lo hi, protected_range moved p lo hi⟩,
    LiveProtection.retain db, ?_, head.trans size.symm,
    fun _ _ h => ReaderDuty.identity h current,
    ⟨0, 15, Nat.le_refl _, by decide, Nat.le_of_eq size.symm⟩, rfl, rfl, ?_, ?_,
    LiveProtection.versioned db, (ReaderDuty.cancel current auth.release).1, auth.eligible⟩
  · rw [auth.observed] <;> rfl
  · intro p lo hi
    exact ⟨protected_range advanced p lo hi, protected_range current p lo (Nat.le_trans hi (Nat.le_of_eq head.symm))⟩
  · exact (SuccessorRun.publication_records run.row run.first run.data run.suffix).1

section
open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export

/-- Open the predecessor at the fence. The later journal identifies the
returned rows, without requiring the old segment to stay open after trim.
The release ends this reservation while its session remains unended. -/
theorem predecessor_read (run : ProducedSuffix.Run R) :
    let db := run.gates.db
    let journal := SuccessorRun.through15 run.row run.first run.data run.suffix
    ∃ rows, _root_.Logkeeper.RecoveredPrefix.select 6 (HistoryA.packets run.row)
        (RecoveredA.retained run.row).records = some rows ∧
      rows = (HistoryA.birthPage run.row).records ∧
      (∀ i : Nat, i < 6 →
        (six db).reach (.pos (i + 1)) ∧ (seated db).reach (.pos (i + 1)) ∧
        SegmentOpenable (PriorWriter.fenced run.row) 1 (i + 1) ∧
        rows[i]? = some (history journal (i + 1))) ∧
      ReaderDuty.Due (census db) 1 db 0 ∧
      Reclaim.apply (census db) none (.release 1 .released) = .ok (releasedGraph db) ∧
      (releasedGraph db).released 1 = some .released ∧
      (releasedGraph db).ended (.session db) = none ∧
      ¬ ReaderDuty.Due (releasedGraph db) 1 db 0 ∧
      (LiveProtection.current db).sessions = [(db, .active ⟨2, [⟨0, none⟩]⟩)] := by
  intro db journal
  obtain ⟨_, _, _, pins, _⟩ := scoped_read run
  have steps : Steps HistoryA.hash [] (SuccessorRun.takeover run.row) journal :=
    ((SuccessorRun.boundary_steps run.row run.first).trans
      (SuccessorRun.append_steps run.row run.first run.data)).trans
      (SuccessorRun.control_prefix run.row run.first run.data run.suffix 15 (by decide))
  obtain ⟨_, rows, read, same, _, actual⟩ := RecoveredA.inherited run.row
    (RecoveredA.retained run.row) rfl (Nat.le_refl 6) steps
  have auth := enrolled run db
  refine ⟨rows, read, same, ?_, auth.held, auth.release, rfl, rfl,
    (ReaderDuty.cancel auth.held auth.release).1, (LiveProtection.active_after_release db).2.2⟩
  intro i hi
  obtain ⟨old, moved⟩ := pins (i + 1) (Nat.succ_pos i) hi
  obtain ⟨_, _, _, _, opened⟩ := RecoveredA.member run.row (Nat.succ_pos i) hi
  exact ⟨old, moved, opened, (actual i hi).1⟩

end

def together (db other : Core.Incarnation) (prior : Nat) : Reclaim.State :=
  { heldGraph db with roots := put 3 (some ⟨.session other, replayTarget prior⟩) (heldGraph db).roots }

def remaining (db other : Core.Incarnation) (prior : Nat) :=
  dropReader (together db other prior)

/-- The extra reservation enters before the release. Even another pin
of the very same session survives cancellation of ID one. -/
theorem overlap (db other : Core.Incarnation) (prior : Nat) :
    let both := together db other prior
    let after := remaining db other prior
    Reclaim.apply (census db) none (.retain (.session other) 3 (replayTarget prior)) = .ok both ∧
    Reclaim.apply both none (.release 1 .released) = .ok after ∧
    ¬ ReaderDuty.Due after 1 db 0 ∧ ReaderDuty.Due after 3 other prior := by
  intro both after
  rw [LiveProtection.observed]
  let s := heldGraph db
  have held : ReaderDuty.Due s 1 db 0 := by
    rw [show s = census db from (LiveProtection.observed db).symm]
    exact LiveProtection.held db
  have valid : (replayTarget prior).valid s := by
    refine ⟨?_, by simp [replayTarget], by simp [replayTarget]⟩
    intro p same
    have eq : prior + 1 = p := Option.some.inj same
    subst p
    exact Nat.zero_lt_succ _
  have covered : Subset (s.expand (replayTarget prior)) s.reach := by
    intro x h
    rcases h with direct | ⟨_, _, bad, _⟩ | ⟨first, p, start, rfl, lo, hi⟩
    · cases x <;> simp [Reclaim.State.explicitName, replayTarget] at direct
    · cases bad
    · have eq : prior + 1 = first := Option.some.inj start
      exact protected_range held p (Nat.lt_of_lt_of_le (eq ▸ Nat.succ_pos prior : 0 < first) lo) hi
  have legal : s.inv := by
    rw [show s = census db from (LiveProtection.observed db).symm]
    exact (apply_sound (LiveProtection.retain db)).1
  have take : Reclaim.apply s none (.retain (.session other) 3 (replayTarget prior)) = .ok both :=
    held_targets_admit s (.session other) 3 _ none legal rfl rfl rfl valid rfl
      (by intro bad; cases bad) covered
  have first : ReaderDuty.Due both 1 db 0 := ⟨rfl, rfl, rfl⟩
  have leave : Reclaim.apply both none (.release 1 .released) = .ok after :=
    LawfulReclamation.release_reader (apply_sound take).1 first rfl
  have frame := ReaderDuty.cancel first leave
  exact ⟨take, leave, frame.1,
    (frame.2.1 3 ⟨.session other, replayTarget prior⟩ (by decide)).mpr ⟨rfl, rfl, rfl⟩⟩

/-- Use a comparison pin starting just above the proposed cut.
Only its seed set is needed, never an installation at that cut. -/
private theorem safe {db other : Core.Incarnation} {prior cut : Nat}
    (covered : cut ≤ 11) (before : cut ≤ prior) :
    TrimSafe (remaining db other prior) cut := by
  let s := remaining db other prior
  let cmp := pinned ⟨db, 11⟩ cut 11 15
  have seeds : Subset s.seeds cmp.seeds := by
    intro x h
    rcases h with head | flight | ⟨j, r, live, expansion⟩
    · exact .inl head
    · exact .inr (.inl flight)
    · by_cases three : j = 3
      · subst j
        have eq : (⟨.session other, replayTarget prior⟩ : Root) = r := Option.some.inj live.1
        subst r
        rcases expansion with direct | ⟨_, _, bad, _⟩ | ⟨first, p, start, rfl, lo, hi⟩
        · cases x <;> simp [Reclaim.State.explicitName, replayTarget] at direct
        · cases bad
        · have eq : prior + 1 = first := Option.some.inj start
          exact .inr (.inr ⟨1, ⟨.session db, replayTarget cut⟩, ⟨rfl, rfl, rfl⟩,
            .inr (.inr ⟨cut + 1, p, rfl, rfl,
              Nat.le_trans (eq ▸ Nat.succ_le_succ before : cut + 1 ≤ first) lo, hi⟩)⟩)
      · by_cases one : j = 1
        · subst j
          cases live.2.2
        · by_cases zero : j = 0
          · subst j
            exact .inr (.inr ⟨0, r, ⟨live.1, rfl, rfl⟩, expansion⟩)
          · have empty := live.1
            simp [s, remaining, dropReader, together, heldGraph, ReaderDuty.seat,
              pinned, reading, Replacement.staged, put, three, one, zero] at empty
  intro p pos hi reached
  exact pin_safe ⟨db, 11⟩ cut 11 15 covered p pos hi
    (closure_mono (fun _ _ edge => edge) seeds _ reached)

theorem criterion (run : ProducedSuffix.Run R) (db other : Core.Incarnation) (prior cut : Nat) :
    Eligible run.input (remaining db other prior) cut ↔ cut ≤ 11 ∧ cut ≤ prior := by
  constructor
  · intro ok
    have cap : cut ≤ 11 := ok.2.2.2.2.1
    have bound := ok.2.2.2.2.2
    have live := (overlap db other prior).2.2.2
    refine ⟨cap, Nat.le_of_not_gt fun early => ?_⟩
    have inside : cut ≤ (remaining db other prior).head := Nat.le_trans cap (show 11 ≤ 15 by decide)
    exact suffix_blocker (after := prior) (id := 3) (root := ⟨.session other, replayTarget prior⟩)
      live rfl early inside ((trim_bound_iff inside).mp bound)
  · rintro ⟨cap, before⟩
    obtain ⟨old, current, previous, next, enough, _⟩ :=
      ((enrolled run db).permission.exactFloor cut).mpr cap
    exact ⟨old, current, previous, next, enough,
      trim_bound_max (Nat.le_trans cap (show 11 ≤ 15 by decide)) (safe cap before)⟩

theorem concurrent (run : ProducedSuffix.Run R) (db other : Core.Incarnation) :
    ∃ both after, Reclaim.apply (census db) none (.retain (.session other) 3 (replayTarget 0)) = .ok both ∧
      Reclaim.apply both none (.release 1 .released) = .ok after ∧
      ReaderDuty.Due after 3 other 0 ∧ ¬ Eligible run.input after 11 := by
  obtain ⟨take, leave, _, live⟩ := overlap db other 0
  exact ⟨_, _, take, leave, live, fun ok =>
    (by decide : ¬ 11 ≤ 0) ((criterion run db other 0 11).mp ok).2⟩

/-- Even the owner at every ID and the entire cancellation table
agree. Erasing only the replay offset loses the answer at eleven. -/
theorem equal_count (run : ProducedSuffix.Run R) (db other : Core.Incarnation) :
    let a := remaining db other 0
    let b := remaining db other 11
    a.database = b.database ∧ a.head = b.head ∧ a.epoch = b.epoch ∧
    a.ended = b.ended ∧ a.released = b.released ∧
    (∀ i, (a.roots i).map Root.owner = (b.roots i).map Root.owner) ∧
    ReaderDuty.Due a 3 other 0 ∧ ReaderDuty.Due b 3 other 11 ∧
    ¬ Eligible run.input a 11 ∧ Eligible run.input b 11 := by
  intro a b
  refine ⟨rfl, rfl, rfl, rfl, rfl, ?_, (overlap db other 0).2.2.2,
    (overlap db other 11).2.2.2, fun ok =>
      (by decide : ¬ 11 ≤ 0) ((criterion run db other 0 11).mp ok).2,
    (criterion run db other 11 11).mpr ⟨Nat.le_refl _, Nat.le_refl _⟩⟩
  intro i
  by_cases same : i = 3
  · subst i
    rfl
  · simp [a, b, remaining, dropReader, together, put, same]

end
end RTDB.System.Multi.ReaderEnrollment
