import RTDB.Reclaim.ReaderDuty
import RTDB.System.Compose.Resources
import RTDB.System.Multi.ProducedSuffix
import RTDB.System.Multi.RetirementA

set_option autoImplicit false

namespace RTDB.System.Multi.LawfulReclamation

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open RTDB.Reclaim RTDB.Reclaim.Replacement
open RootPublication
open SuccessorRun (through15 liveGen)
open RetirementA (Issued PublishedPack ManifestCovers LiveDropGate journalledDisposition)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {R : Type}

def book (x : PublishedSuccessor.Input R) :=
  (single x.base.catalog).finish x.written.catalog x.prior x.later

/-- Both observations must agree with the slots left by the second edit.
The reader census can change independently of this inventory. -/
def Eligible (x : PublishedSuccessor.Input R) (s : Reclaim.State) (through : Nat) : Prop :=
  (x.previous.bind fun slot => slot.winner) = some (x.tag x.old) ∧
  (x.current.bind fun slot => slot.winner) = some x.written.catalog ∧
  ((book x).value.roots 6).winner = some (x.tag x.old) ∧
  ((book x).value.roots 11).winner = some x.written.catalog ∧
  through ≤ x.candidate.ref.through ∧ through ≤ trimBound s

def heldGraph (db : Core.Incarnation) :=
  ReaderDuty.seat (pinned ⟨db, 11⟩ 0 11 15) 2

def releasedGraph (db : Core.Incarnation) :=
  ReaderDuty.seat (drained ⟨db, 11⟩ 0 11 15) 2

/-- The object name denotes the scoped checkpoint at its cut.
Correspondence of the external incarnation with the catalog database,
file custody and physical member steps remain separate obligations. -/
structure Permission (run : ProducedSuffix.Run R) (db : Core.Incarnation) : Prop where
  reader : ReaderDuty.Succession ⟨db, 11⟩ 0 11 15
  blocked : ¬ Eligible run.input (heldGraph db) 6
  exactFloor : ∀ n, Eligible run.input (releasedGraph db) n ↔ n ≤ 11
  tail : ∀ p : Nat, 11 < p → p ≤ 15 → (installed ⟨db, 11⟩ 0 11 15).reach (.pos p)

variable {run : ProducedSuffix.Run R} {db : Core.Incarnation}

theorem Permission.handoff (h : Permission run db) : Handoff ⟨db, 11⟩ 0 11 15 :=
  h.reader.handoff

theorem Permission.covered (h : Permission run db) : 6 ≤ run.input.candidate.ref.through :=
  ((h.exactFloor 6).mpr (by decide)).2.2.2.2.1

theorem permit (run : ProducedSuffix.Run R) (db : Core.Incarnation) : Permission run db := by
  let x := run.input
  have path := ReaderDuty.succession ⟨db, 11⟩ 0 11 15 (by decide) (by decide)
  obtain ⟨old, _, current⟩ := PublishedSuccessor.readback x run.decoded
  obtain ⟨six, eleven, _⟩ := guarded_pair x.old x.base.catalog (x.tag x.old)
    x.written.catalog x.earlier x.later run.decoded.early run.decoded.late
  refine ⟨path, ?_, ?_, ?_⟩
  · intro allowed
    have cap : 6 ≤ trimBound (heldGraph db) := allowed.2.2.2.2.2
    exact (by decide : ¬ 6 ≤ 0) (Nat.le_trans cap (Nat.le_of_eq path.heldBound))
  · intro n
    constructor
    · intro allowed
      exact Nat.le_trans allowed.2.2.2.2.2 (Nat.le_of_eq path.releasedBound)
    · intro below
      exact ⟨old, current, six, eleven, below, Nat.le_trans below (Nat.le_of_eq path.releasedBound.symm)⟩
  · intro p lo hi
    obtain ⟨_, _, _, _, _, _, live⟩ := ReaderDuty.separation path (by decide) (by decide)
    exact .seed (.inr (.inr ⟨0, recoveryRoot ⟨db, 11⟩ 11, live,
      .inr (.inr ⟨12, p, rfl, rfl, lo, hi⟩)⟩))

/-- The journal alone does not determine the separately stored ledger image.
The consumer must bind the complete pre-operation census for the same
database and head. A projection of the log alone cannot supply this equality. -/
structure Authorization (run : ProducedSuffix.Run R) (db : Core.Incarnation)
    (census : Reclaim.State) : Prop where
  observed : census = heldGraph db
  permission : Permission run db
  held : ReaderDuty.Due census 1 db 0
  release : Reclaim.apply census none (.release 1 .released) = .ok (releasedGraph db)
  eligible : Eligible run.input (releasedGraph db) 11

theorem authorize (run : ProducedSuffix.Run R) (db : Core.Incarnation)
    (census : Reclaim.State) (observed : census = heldGraph db) :
    Authorization run db census := by
  subst census
  have h := permit run db
  exact ⟨rfl, h, h.reader.held, h.reader.release, (h.exactFloor 11).mpr (Nat.le_refl _)⟩

/-- An independent pin in the observed census rules out this particular
authorization even when the publication records are identical. -/
theorem competing_reader {census : Reclaim.State} {i first : Nat} {root : Root}
    (other : i ≠ 1) (live : census.live i root) (start : root.target.suffix = some first)
    (positive : 0 < first) (early : first ≤ 11) : ¬ Authorization run db census := by
  intro auth
  have kept := ((ReaderDuty.cancel auth.held auth.release).2.1 i root other).mpr live
  have limit := remaining_pin kept start positive (Nat.le_trans early (show 11 ≤ 15 by decide))
  exact Nat.not_lt_of_ge (Nat.le_trans early auth.eligible.2.2.2.2.2) limit

/-- Project completion onto the graph returned by cancellation, retaining epoch two.
Authorization alone leaves the old floor in place.
The application floor is inclusive, so the first retained control is twelve. -/
theorem floor_projection (h : Permission run db) :
    let after := releasedGraph db
    let next := { after with floor := (finished 0 11).floor }
    (authorized 0 11).floor = 0 ∧ next = ReaderDuty.seat (installed ⟨db, 11⟩ 0 11 15) 2 ∧
    next.inv ∧ next.floor = 11 ∧ next.reach (.obj ⟨db, 11⟩) ∧
    (∀ p : Nat, 0 < p → p ≤ 15 → (next.reach (.pos p) ↔ 11 < p)) ∧
    [run.input.rows 12, run.input.rows 13, run.input.rows 14, run.input.rows 15] =
      [run.input.suffix 12, run.input.suffix 13, run.input.suffix 14, run.input.suffix 15] := by
  intro after next
  obtain ⟨_, _, _, _, _, safe, live⟩ := ReaderDuty.separation h.reader (by decide) (by decide)
  have legal := (apply_sound h.reader.release).1
  have floor : next.floor = 11 := h.handoff.floor
  have inv : next.inv := by
    refine ⟨legal.1, ?_, legal.2.2⟩
    intro p pos hi
    rw [floor] at hi
    exact safe p pos hi
  refine ⟨rfl, rfl, inv, floor, .seed (.inr (.inr ⟨0, _, live, .inl List.mem_cons_self⟩)), ?_, rfl⟩
  intro p pos hi
  exact ⟨fun reached => Nat.lt_of_not_ge fun low => safe p pos low reached,
    fun lo => h.tail p lo hi⟩

/-- Keep the same publication and take the independent hold before releasing
reader 1. The release succeeds on both branches. Only one can pass six. -/
theorem second_pin (h : Permission run db) :
    Eligible run.input (releasedGraph db) 6 ∧
    ∃ both after, Reclaim.apply (pinned ⟨db, 11⟩ 0 11 15) (some 1)
        (.retain (.hold 3) 3 (replayTarget 0)) = .ok both ∧
      Reclaim.apply both none (.release 1 .released) = .ok after ∧
      after.released 1 = some .released ∧ after.live 3 ⟨.hold 3, replayTarget 0⟩ ∧
      ¬ Eligible run.input after 6 := by
  obtain ⟨both, after, enter, leave, ended, live, cap⟩ :=
    overlapping_hold h.handoff (by decide) (by decide)
  refine ⟨(h.exactFloor 6).mpr (by decide), both, after, enter, leave, ended, live, ?_⟩
  intro allowed
  exact (by decide : ¬ 6 ≤ 0) (Nat.le_trans allowed.2.2.2.2.2 (Nat.le_of_eq cap))

theorem release_reader {s : Reclaim.State} {i : RootId} {r : Root}
    (legal : s.inv) (held : s.live i r) (ordinary : recoveryOwner r.owner = false) :
    Reclaim.apply s none (.release i .released) =
      .ok { s with released := put i (some .released) s.released } := by
  let t := { s with released := put i (some .released) s.released }
  have prior : ∀ j root, t.live j root → j ≠ i ∧ s.live j root := by
    intro j root live
    have free := live.2.2
    by_cases same : j = i
    · simp [t, same] at free
    · exact ⟨same, live.1, live.2.1, by simpa [t, put, same] using free⟩
  have seeds : Subset t.seeds s.seeds := by
    intro x h
    rcases h with h | h | ⟨j, root, live, expansion⟩
    · exact .inl h
    · exact .inr (.inl h)
    · exact .inr (.inr ⟨j, root, (prior j root live).2, expansion⟩)
  have subset : Subset t.reach s.reach := closure_mono (fun _ _ edge => edge) seeds
  refine apply_of_draft (s := s) (after := t) (epoch := none) (op := .release i .released)
    rfl ?_ ⟨fun x h => legal.1 x (subset x h),
      fun p pos hi h => legal.2.1 p pos hi (subset _ h), legal.2.2⟩ ?_
  · simp [draft, held.1, held.2.2, t]
  · rintro ⟨j, root, cut, live, own, known⟩
    have other : j ≠ i := by
      intro same
      subst j
      have eq := Option.some.inj (held.1.symm.trans live.1)
      rw [eq, own] at ordinary
      cases ordinary
    exact ⟨j, root, cut, ⟨live.1, live.2.1, by simpa [t, put, other] using live.2.2⟩,
      own, known⟩

/-- Use the store's actual version, owner and root table.
The journal head requires independent correspondence to the ledger.
Neither a successful publication nor reader cancellation establishes it.
All other roots, in-flight allocations and graph edges enter the residual test. -/
theorem ledger_release (run : ProducedSuffix.Run R) (store : Compose.Store)
    (db : Core.Incarnation) (ledger : Compose.Ledger) (stored : store.ledgers db = some ledger)
    (legal : ledger.image.inv) (head : ledger.image.head = 15)
    (held : ReaderDuty.Due ledger.image 1 db 0)
    (basis : ledger.image.live 0 (recoveryRoot ⟨db, 11⟩ 11)) :
    ∃ after, Compose.Ledger.Next (store.ledgers db)
        (.update ledger.version none (.release 1 .released)) (some ⟨ledger.version + 1, after⟩) ∧
      after.database = db ∧ after.roots = ledger.image.roots ∧
      after.live 0 (recoveryRoot ⟨db, 11⟩ 11) ∧
      (∀ p : Nat, 11 < p → p ≤ 15 → after.reach (.pos p)) ∧
      ∀ n : Nat, n ≤ 11 → (Eligible run.input after n ↔
        ∀ p, 0 < p → p ≤ n → ¬ Reach ledger.image.edges (ReaderDuty.remaining ledger.image 1) (.pos p)) := by
  let after := { ledger.image with released := put 1 (some .released) ledger.image.released }
  have release : Reclaim.apply ledger.image none (.release 1 .released) = .ok after :=
    release_reader legal held rfl
  have frame := ReaderDuty.cancel held release
  have live := (frame.2.1 0 (recoveryRoot ⟨db, 11⟩ 11) (by decide)).mpr basis
  refine ⟨after, ?_, store.ledgerKeys db ledger stored, rfl, live, ?_, ?_⟩
  · rw [stored]
    exact .update release
  · intro p lo hi
    exact .seed (.inr (.inr ⟨0, _, live,
      .inr (.inr ⟨12, p, rfl, rfl, lo, Nat.le_trans hi (Nat.le_of_eq head.symm)⟩)⟩))
  · intro n below
    have applied := Nat.le_trans below (Nat.le_trans (show 11 ≤ 15 by decide) (Nat.le_of_eq head.symm))
    rw [← ReaderDuty.residual held release applied]
    let x := run.input
    obtain ⟨old, _, current⟩ := PublishedSuccessor.readback x run.decoded
    obtain ⟨priorSlot, slot, _⟩ := guarded_pair x.old x.base.catalog (x.tag x.old)
      x.written.catalog x.earlier x.later run.decoded.early run.decoded.late
    exact ⟨fun h => h.2.2.2.2.2, fun safe => ⟨old, current, priorSlot, slot, below, safe⟩⟩

/-- Two starts in the same epoch. The later hold permits the predecessor
sweep but keeps position seven until its own cancellation.
The comparison graph at six is only an upper bound on reachability. -/
theorem staggered_release (h : Permission run db) :
    ∃ both middle last,
      Reclaim.apply (heldGraph db) (some 2) (.retain (.hold 3) 3 (replayTarget 6)) = .ok both ∧
      Reclaim.apply both none (.release 1 .released) = .ok middle ∧
      middle.live 3 ⟨.hold 3, replayTarget 6⟩ ∧ trimBound middle = 6 ∧
      Eligible run.input middle 6 ∧ ¬ Eligible run.input middle 11 ∧
      Reclaim.apply middle none (.release 3 .released) = .ok last ∧
      last.released 1 = some .released ∧ last.released 3 = some .released ∧
      last.roots = both.roots ∧ Eligible run.input last 11 := by
  let s := heldGraph db
  let hold : Root := ⟨.hold 3, replayTarget 6⟩
  let both := { s with roots := put 3 (some hold) s.roots }
  let middle := dropReader both
  let last := { middle with released := put 3 (some .released) middle.released }
  have covered : Subset (s.expand hold.target) s.reach := by
    intro x expanded
    rcases expanded with direct | ⟨_, _, bad, _⟩ | ⟨first, p, start, rfl, lo, hi⟩
    · cases x <;> simp [Reclaim.State.explicitName, hold, replayTarget] at direct
    · cases bad
    · have eq : 7 = first := Option.some.inj start
      exact .seed (.inr (.inr ⟨1, ⟨.session db, replayTarget 0⟩, h.reader.held, .inr (.inr ⟨1, p, rfl, rfl,
        by omega, hi⟩)⟩))
  have valid : hold.target.valid s := by
    refine ⟨?_, by simp [hold, replayTarget], by simp [hold, replayTarget]⟩
    intro p same
    have eq : 7 = p := Option.some.inj same
    subst p
    exact (by decide : 0 < 7)
  have takeHold : Reclaim.apply s (some 2) (.retain hold.owner 3 hold.target) = .ok both :=
    held_targets_admit s hold.owner 3 hold.target (some 2) (apply_sound h.reader.transfer).1
      rfl rfl rfl valid rfl (by intro bad; cases bad) covered
  have first : both.live 1 ⟨.session db, replayTarget 0⟩ := ⟨rfl, rfl, rfl⟩
  have leave : Reclaim.apply both none (.release 1 .released) = .ok middle :=
    release_reader (apply_sound takeHold).1 first rfl
  have live : middle.live 3 hold := ⟨rfl, rfl, rfl⟩
  have finish : Reclaim.apply middle none (.release 3 .released) = .ok last :=
    release_reader (apply_sound leave).1 live rfl
  let cmp := pinned ⟨db, 11⟩ 6 11 15
  have seeds : Subset middle.seeds cmp.seeds := by
    intro x seed
    rcases seed with a | b | ⟨j, r, alive, target⟩
    · exact .inl a
    · exact .inr (.inl b)
    · by_cases three : j = 3
      · subst j
        have eq : hold = r := Option.some.inj alive.1
        subst r
        exact .inr (.inr ⟨1, ⟨.session db, replayTarget 6⟩, ⟨rfl, rfl, rfl⟩, target⟩)
      · by_cases one : j = 1
        · subst j
          have bad := alive.2.2
          cases bad
        · by_cases zero : j = 0
          · subst j
            exact .inr (.inr ⟨0, r, ⟨alive.1, rfl, rfl⟩, target⟩)
          · have entry := alive.1
            simp [middle, dropReader, both, s, heldGraph, ReaderDuty.seat, pinned,
              reading, Replacement.staged, put, three, one, zero] at entry
  have six : TrimSafe cmp 6 :=
    (trim_bound_iff (s := cmp) (through := 6) (show 6 ≤ 15 by decide)).mp
      (Nat.le_of_eq (handoff ⟨db, 11⟩ 6 11 15 (by decide) (by decide)).heldBound.symm)
  have safe : TrimSafe middle 6 := fun p pos hi reached =>
    six p pos hi (closure_mono (fun _ _ edge => edge) seeds _ reached)
  have bound : trimBound middle = 6 := Nat.le_antisymm
    (Nat.le_of_lt_succ (remaining_pin (first := 7) live rfl (by decide) (show 7 ≤ 15 by decide)))
    (trim_bound_max (show 6 ≤ 15 by decide) safe)
  have finalSeeds : Subset last.seeds (releasedGraph db).seeds := by
    intro x seed
    rcases seed with a | b | ⟨j, r, alive, target⟩
    · exact .inl a
    · exact .inr (.inl b)
    · by_cases three : j = 3
      · subst j
        have bad := alive.2.2
        cases bad
      · have entry : put 3 (some hold) s.roots j = some r := alive.1
        have free : put 3 (some Reason.released) middle.released j = none := alive.2.2
        rw [put, ite_eq_right three] at entry free
        exact .inr (.inr ⟨j, r, ⟨entry, rfl, free⟩, target⟩)
  obtain ⟨old, current, priorSlot, slot, cap, bound11⟩ := (h.exactFloor 11).mpr (Nat.le_refl _)
  have safeLast : TrimSafe last 11 := fun p pos hi reached =>
    trim_bound_safe (releasedGraph db) p pos (Nat.le_trans hi bound11)
      (closure_mono (fun _ _ edge => edge) finalSeeds _ reached)
  refine ⟨both, middle, last, takeHold, leave, live, bound,
    ⟨old, current, priorSlot, slot, h.covered, Nat.le_of_eq bound.symm⟩, ?_, finish,
    rfl, rfl, rfl, old, current, priorSlot, slot, cap,
    trim_bound_max (show 11 ≤ 15 by decide) safeLast⟩
  intro allowed
  exact (by decide : ¬ 11 ≤ 6) (Nat.le_trans allowed.2.2.2.2.2 (Nat.le_of_eq bound))

/-- Delay only the last lease check. The pending put still protects its
catalog, but even the released graph cannot promote it to a trim basis. -/
theorem delayed_upload (h : Permission run db) :
    let x := run.input
    let late := { x with later := { x.later with beforeAppend := x.later.rootIssued + 600000000 } }
    ((book late).value.roots 11).protects x.written.catalog ∧
    ((book late).value.roots 11).winner = none ∧
    ¬ Eligible late (releasedGraph db) 11 ∧ Eligible x (releasedGraph db) 11 := by
  intro x late
  have early : x.prior = (boundary x.old).registered (x.tag x.old)
      ⟨0, NativePublication.empty (List R)⟩ := by
    unfold PublishedSuccessor.Input.prior
    rw [Plan.finish, ite_eq_left run.decoded.early]
  have fresh : x.prior.value.epoch ≤ (single x.base.catalog).epoch := by
    rw [early] <;> exact Nat.le_refl 2
  have free : (x.prior.value.roots 11).winner = none := by
    have closed := (covered_iff (boundary x.old) (by decide : 6 ≤ 8)).2 rfl
    rw [early, Plan.registered, closed] <;> rfl
  have stage : x.later.canStage = true := by
    have ok : x.later.accepts = true := run.decoded.late
    simp only [Checks.accepts, Bool.and_eq_true] at ok
    exact ok.1.1
  have stop : late.later.accepts ≠ true := by
    simp [late, Checks.accepts, margin_equality]
  have pending : book late = (single x.base.catalog).pending x.written.catalog x.prior := by
    unfold book
    rw [Plan.finish, ite_eq_right stop, ite_eq_left (show late.later.canStage = true from stage)] <;> rfl
  have pendingSlot := RootPublication.staged (catalog := x.written.catalog) fresh
  have absent : ((book late).value.roots 11).winner = none := by
    rw [pending]
    exact pendingSlot.2.trans free
  refine ⟨by rw [pending]; exact pendingSlot.1, absent, ?_, (h.exactFloor 11).mpr (Nat.le_refl _)⟩
  intro permitted
  have bad := absent.symm.trans permitted.2.2.2.1
  cases bad

/-- The archive gate reads the actual surviving predecessor slot.
The named oldest segment has no older pending predecessor.
Neither the recorded suspension reading nor issued packs follow from the cut. -/
theorem segment_gate (h : Permission run db) (readThrough lease : Nat)
    (issued : Issued R) (manifest : List (PublishedPack R))
    (packs : ManifestCovers issued
      (through15 run.input.row run.input.first run.input.data run.input.suffix)
      HistoryA.genesis ⟨1, 1, 6⟩ manifest) :
    let x := run.input
    let s := through15 x.row x.first x.data x.suffix
    let cp : Checkpoint (NativeHistory.Digest R) R :=
      ⟨6, chainTo NativeHistory.link NativeHistory.seed (s.log 1) 6, s.log 1, .sealed 1⟩
    let gate := fun graph => LiveDropGate issued (x.tag x.old) s ⟨1, 1, 6⟩ HistoryA.genesis
      2 cp (book x).value.roots (min (trimBound graph) readThrough) false manifest
    ¬ gate (heldGraph db) ∧
    (gate (releasedGraph db) ↔ 6 ≤ readThrough) ∧
    (6 ≤ readThrough →
      journalledDisposition (gate (releasedGraph db)) .absent .pending = (.pending, .pending) ∧
      journalledDisposition (gate (releasedGraph db)) .absent (.retired lease) =
        (.dropped, .settled lease)) := by
  intro x s cp gate
  have permitted := (h.exactFloor 6).mpr (by decide)
  have grant : 6 ≤ readThrough → gate (releasedGraph db) := by
    intro read
    have sealedAt : s.sealed 1 = some ⟨6, HistoryA.votes, 39⟩ := rfl
    have verified : cp.Verified NativeHistory.link NativeHistory.seed s :=
      ⟨rfl, _, sealedAt, rfl, rfl⟩
    exact ⟨rfl, by decide, ⟨liveGen, 39, rfl, rfl, rfl⟩, ⟨_, sealedAt, rfl⟩,
      rfl, rfl, verified, permitted.2.2.1, Nat.le_min.mpr ⟨permitted.2.2.2.2.2, read⟩,
      rfl, ⟨1, rfl⟩, packs⟩
  refine ⟨?_, ⟨fun g => Nat.le_trans g.readerCovered (Nat.min_le_right _ _), grant⟩, ?_⟩
  · intro g
    exact h.blocked ⟨permitted.1, permitted.2.1, permitted.2.2.1, permitted.2.2.2.1,
      h.covered, Nat.le_trans g.readerCovered (Nat.min_le_left _ _)⟩
  · intro read
    simp [journalledDisposition, grant read, RetirementA.beginLedger, RetirementA.settleLedger]

end

#print axioms permit
#print axioms authorize
#print axioms competing_reader
#print axioms floor_projection
#print axioms second_pin
#print axioms ledger_release
#print axioms staggered_release
#print axioms delayed_upload
#print axioms segment_gate

end RTDB.System.Multi.LawfulReclamation
