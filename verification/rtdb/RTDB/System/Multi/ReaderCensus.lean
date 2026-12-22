import RTDB.Reclaim.ReaderDuty
import RTDB.System.Multi.LawfulReclamation

/-!
Multi-reader census on any replacement handoff `Replacement.pinned image prior cut head`
after the successor writer installs its epoch (`ReaderDuty.succession`).
The two epochs are the writers' own: `old` published and retained the checkpoint and
`writer` succeeded it. The census keeps no numbering of its own.
`ReaderRelease.Released.census` instantiates it on a published winner's own image,
so the customer chain supplies the image, predecessor, cut and head.
No position is fixed here.

Three readers with distinct rights are live at once beside the recovery root:
the old session at the predecessor, a writer-granted history hold from a later
position `mid` before the cut, and a new session from the cut. The hold enters
after the old reader under the installed epoch only, and still vetoes trim past
`mid` once the old reader leaves. The two old releases commute and leave the new
reader, which never vetoes the cut. The hold may lapse instead of being released:
its expiry yields the same bound and live census. Spent IDs make stale releases identity steps,
and an interrupted new session can neither re-enrol nor hand its ID to a
successor session. Past the cut only a further rotation lifts the recovery veto.
-/

set_option autoImplicit false

namespace RTDB.System.Multi.ReaderCensus

open RTDB.Reclaim
open RTDB.Reclaim.Replacement (recoveryRoot pinned drained handoff remaining_pin)
open LawfulReclamation (release_reader)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

/-- One census on a published checkpoint: the image whose recovery root is
installed at `cut`, the successor session, the old reader's predecessor, the
delayed hold's predecessor, the applied head and the epochs of the writer that
retained the checkpoint and of its successor, under which the readers leave. -/
structure Shape where
  image : Core.ObjectName
  fresh : Core.Incarnation
  prior : Nat
  mid : Nat
  cut : Nat
  head : Nat
  old : Epoch
  writer : Epoch
  early : prior ≤ mid
  advance : mid < cut
  applied : cut ≤ head
  succeeds : old < writer

theorem Shape.below (c : Shape) : c.prior < c.cut := Nat.lt_of_le_of_lt c.early c.advance

variable (c : Shape)

/-- The old session reader, enrolled at the predecessor. -/
def oldReader : Reclaim.Root := ⟨.session c.image.incarnation, replayTarget c.prior⟩

/-- A history hold granted by the replacement writer from `mid`. -/
def hold : Reclaim.Root := ⟨.hold 3, replayTarget c.mid⟩

/-- A new session reader, enrolled at the cut. -/
def newReader : Reclaim.Root := ⟨.session c.fresh, replayTarget c.cut⟩

def basis : Reclaim.Root := recoveryRoot c.image c.cut

/-- The handoff after the replacement writer installs its epoch. -/
def heldGraph : Reclaim.State := ReaderDuty.seat (pinned c.image c.prior c.cut c.head) c.writer

def releasedGraph : Reclaim.State := ReaderDuty.seat (drained c.image c.prior c.cut c.head) c.writer

def withHold : Reclaim.State :=
  let s := heldGraph c
  { s with roots := put 3 (some (hold c)) s.roots }

/-- Recovery root 0, old reader 1, hold 3 and new reader 4 are all live. -/
def census : Reclaim.State :=
  let s := withHold c
  { s with roots := put 4 (some (newReader c)) s.roots }

def oldLeft : Reclaim.State :=
  let s := census c
  { s with released := put 1 (some .released) s.released }

def holdLeft : Reclaim.State :=
  let s := census c
  { s with released := put 3 (some .released) s.released }

def vacated : Reclaim.State :=
  let s := oldLeft c
  { s with released := put 3 (some .released) s.released }

/-- Completion projected onto the graph: the inclusive floor is the cut. -/
def successor : Reclaim.State := { vacated c with floor := c.cut }

theorem path : ReaderDuty.Succession c.image c.prior c.cut c.head c.old c.writer :=
  ReaderDuty.succession c.image c.prior c.cut c.head c.below c.applied c.succeeds

theorem held_inv : (heldGraph c).inv := (apply_sound (path c).transfer).1

/-- The live recovery basis caps the bound at the cut, also when the cut is the head. -/
theorem capped {s : Reclaim.State} (live : s.live 0 (basis c)) (head : s.head = c.head) :
    trimBound s ≤ c.cut := by
  rcases Nat.lt_or_eq_of_le c.applied with later | same
  · exact Nat.le_of_lt_succ (remaining_pin (first := c.cut + 1) live rfl (Nat.zero_lt_succ _)
      (by rw [head]; exact Nat.succ_le_of_lt later))
  · exact Nat.le_trans (trim_bound_le_head s) (Nat.le_of_eq (head.trans same.symm))

/-- Any state whose recovery root is live already reaches the suffix a reader
at the cut asks for, so such a reader adds no reachability. -/
theorem suffix_covered {s : Reclaim.State} (live : s.live 0 (basis c)) :
    Subset (s.expand (replayTarget c.cut)) s.reach := by
  intro x expanded
  rcases expanded with direct | ⟨_, _, bad, _⟩ | ⟨first, p, start, rfl, lo, hi⟩
  · cases x <;> simp [Reclaim.State.explicitName, replayTarget] at direct
  · simp [replayTarget] at bad
  · have eq : c.cut + 1 = first := Option.some.inj start
    subst eq
    exact .seed (.inr (.inr ⟨0, basis c, live, .inr (.inr ⟨c.cut + 1, p, rfl, rfl, lo, hi⟩)⟩))

/-- Reader epochs: the hold is a writer right, granted only under the installed
epoch. The predecessor epoch is refused. A session reader needs no epoch. -/
theorem stale_grant :
    Reclaim.apply (heldGraph c) (some c.old) (.retain (hold c).owner 3 (hold c).target) =
      .error .notInstalled := by
  have refused : (Op.retain (hold c).owner 3 (hold c).target).fenced (heldGraph c)
      (some c.old) = true := by
    simp [Op.fenced, Op.writerOnly, hold, heldGraph, ReaderDuty.seat, Nat.ne_of_lt c.succeeds]
  simp [Reclaim.apply, refused]

theorem enter_hold :
    Reclaim.apply (heldGraph c) (some c.writer) (.retain (hold c).owner 3 (hold c).target) =
      .ok (withHold c) := by
  have covered : Subset ((heldGraph c).expand (hold c).target) (heldGraph c).reach := by
    intro x expanded
    rcases expanded with direct | ⟨_, _, bad, _⟩ | ⟨first, p, start, rfl, lo, hi⟩
    · cases x <;> simp [Reclaim.State.explicitName, hold, replayTarget] at direct
    · simp [hold, replayTarget] at bad
    · have eq : c.mid + 1 = first := Option.some.inj start
      subst eq
      exact .seed (.inr (.inr ⟨1, oldReader c, ⟨rfl, rfl, rfl⟩,
        .inr (.inr ⟨c.prior + 1, p, rfl, rfl, Nat.le_trans (Nat.succ_le_succ c.early) lo, hi⟩)⟩))
  have valid : (hold c).target.valid (heldGraph c) := by
    refine ⟨?_, by simp [hold, replayTarget], by simp [hold, replayTarget]⟩
    intro p same
    have eq : c.mid + 1 = p := Option.some.inj same
    subst eq
    exact Nat.lt_succ_of_le c.early
  exact held_targets_admit (heldGraph c) (hold c).owner 3 (hold c).target (some c.writer)
    (held_inv c) rfl rfl rfl valid (by simp [Op.fenced, heldGraph, ReaderDuty.seat]) (by intro bad; cases bad) covered

/-- A reader session needs no writer epoch. -/
theorem enter_new :
    Reclaim.apply (withHold c) none (.retain (.session c.fresh) 4 (replayTarget c.cut)) =
      .ok (census c) := by
  have valid : (replayTarget c.cut).valid (withHold c) := by
    refine ⟨?_, by simp [replayTarget], by simp [replayTarget]⟩
    intro p same
    have eq : c.cut + 1 = p := Option.some.inj same
    subst eq
    exact Nat.lt_succ_of_le (Nat.le_of_lt c.below)
  exact held_targets_admit (withHold c) (.session c.fresh) 4 (replayTarget c.cut) none
    (apply_sound (enter_hold c)).1 rfl rfl rfl valid rfl (by intro bad; cases bad)
    (suffix_covered c ⟨rfl, rfl, rfl⟩)

theorem census_inv : (census c).inv := (apply_sound (enter_new c)).1

/-- While the old reader is live nothing past the predecessor can be trimmed,
and the installed floor already allows the predecessor itself. -/
theorem census_bound : trimBound (census c) = c.prior := by
  have cap := remaining_pin (s := census c) (id := 1) (root := oldReader c)
    (first := c.prior + 1) ⟨rfl, rfl, rfl⟩ rfl (Nat.zero_lt_succ _)
    (Nat.le_trans (Nat.succ_le_of_lt c.below) c.applied)
  have safe : TrimSafe (census c) c.prior := fun p pos hi => (census_inv c).2.1 p pos hi
  exact Nat.le_antisymm (Nat.le_of_lt_succ cap)
    (trim_bound_max (Nat.le_trans (Nat.le_of_lt c.below) c.applied) safe)

theorem leave_old :
    Reclaim.apply (census c) none (.release 1 .released) = .ok (oldLeft c) :=
  release_reader (r := oldReader c) (census_inv c) ⟨rfl, rfl, rfl⟩ rfl

theorem leave_hold :
    Reclaim.apply (oldLeft c) none (.release 3 .released) = .ok (vacated c) :=
  release_reader (r := hold c) (apply_sound (leave_old c)).1 ⟨rfl, rfl, rfl⟩ rfl

theorem leave_hold_first :
    Reclaim.apply (census c) none (.release 3 .released) = .ok (holdLeft c) :=
  release_reader (r := hold c) (census_inv c) ⟨rfl, rfl, rfl⟩ rfl

/-- The reverse arrival order reaches the identical census. -/
theorem leave_old_second :
    Reclaim.apply (holdLeft c) none (.release 1 .released) = .ok (vacated c) := by
  have step := release_reader (i := 1) (r := oldReader c)
    (apply_sound (leave_hold_first c)).1 ⟨rfl, rfl, rfl⟩ rfl
  have same : ({ holdLeft c with
      released := put 1 (some .released) (holdLeft c).released } : Reclaim.State) =
      vacated c := by
    show ({ census c with
      released := put 1 (some Reclaim.Reason.released) (put 3 (some .released) (census c).released) } :
          Reclaim.State) =
      { census c with
        released := put 3 (some Reclaim.Reason.released) (put 1 (some .released) (census c).released) }
    rw [ReaderDuty.put_comm (by decide : (1 : Nat) ≠ 3)]
  rw [← same]
  exact step

/-- Releasing the hold first moves nothing: the old reader still holds the
predecessor. -/
theorem hold_left_bound : trimBound (holdLeft c) = c.prior := by
  have cap := remaining_pin (s := holdLeft c) (id := 1) (root := oldReader c)
    (first := c.prior + 1) ⟨rfl, rfl, rfl⟩ rfl (Nat.zero_lt_succ _)
    (Nat.le_trans (Nat.succ_le_of_lt c.below) c.applied)
  have safe : TrimSafe (holdLeft c) c.prior :=
    fun p pos hi => (apply_sound (leave_hold_first c)).1.2.1 p pos hi
  exact Nat.le_antisymm (Nat.le_of_lt_succ cap)
    (trim_bound_max (Nat.le_trans (Nat.le_of_lt c.below) c.applied) safe)

/-- Delayed veto: the hold entered after the old reader, so releasing the old
reader moves the bound only to `mid`. The bound is exact. -/
theorem old_left_bound : trimBound (oldLeft c) = c.mid := by
  let s := oldLeft c
  let cmp := pinned c.image c.mid c.cut c.head
  have seeds : Subset s.seeds cmp.reach := by
    intro x seed
    rcases seed with a | b | ⟨j, r, alive, target⟩
    · exact .seed (.inl a)
    · exact .seed (.inr (.inl b))
    · by_cases three : j = 3
      · subst j
        have eq : hold c = r := Option.some.inj alive.1
        subst r
        exact .seed (.inr (.inr ⟨1, ⟨.session c.image.incarnation, replayTarget c.mid⟩,
          ⟨rfl, rfl, rfl⟩, target⟩))
      · by_cases four : j = 4
        · subst j
          have eq : newReader c = r := Option.some.inj alive.1
          subst r
          exact suffix_covered c (s := cmp) ⟨rfl, rfl, rfl⟩ x target
        · by_cases one : j = 1
          · subst j
            have bad := alive.2.2
            cases bad
          · by_cases zero : j = 0
            · subst j
              exact .seed (.inr (.inr ⟨0, r, ⟨alive.1, rfl, rfl⟩, target⟩))
            · have entry := alive.1
              simp [s, oldLeft, census, withHold, heldGraph, ReaderDuty.seat, pinned,
                Replacement.reading, Replacement.staged, put, three, four, one, zero] at entry
  have within : c.mid ≤ c.head := Nat.le_trans (Nat.le_of_lt c.advance) c.applied
  have midSafe : TrimSafe cmp c.mid :=
    (trim_bound_iff (s := cmp) (through := c.mid) within).mp
      (Nat.le_of_eq (handoff c.image c.mid c.cut c.head c.advance c.applied).heldBound.symm)
  have safe : TrimSafe s c.mid := fun p pos hi reached =>
    midSafe p pos hi (closure_least seeds (fun _ _ h e => .edge h e) _ reached)
  have veto : trimBound s ≤ c.mid :=
    ReaderDuty.delayed_veto (leave_old c) (by decide : (3 : Nat) ≠ 1)
      (root := hold c) ⟨rfl, rfl, rfl⟩ rfl (Nat.le_trans (Nat.succ_le_of_lt c.advance) c.applied)
  exact Nat.le_antisymm veto (trim_bound_max within safe)

/-- After both old releases the bound is exactly the cut. The new reader is
live and never vetoes the cut, and the recovery basis stops the bound there. -/
theorem vacated_bound : trimBound (vacated c) = c.cut := by
  let s := vacated c
  let r := releasedGraph c
  have seeds : Subset s.seeds r.reach := by
    intro x seed
    rcases seed with a | b | ⟨j, root, alive, target⟩
    · exact .seed (.inl a)
    · exact .seed (.inr (.inl b))
    · by_cases four : j = 4
      · subst j
        have eq : newReader c = root := Option.some.inj alive.1
        subst root
        exact suffix_covered c (s := r) ⟨rfl, rfl, rfl⟩ x target
      · by_cases zero : j = 0
        · subst j
          exact .seed (.inr (.inr ⟨0, root, ⟨alive.1, rfl, rfl⟩, target⟩))
        · by_cases one : j = 1
          · subst j
            have bad := alive.2.2
            cases bad
          · by_cases three : j = 3
            · subst j
              have bad := alive.2.2
              cases bad
            · have entry := alive.1
              simp [s, vacated, oldLeft, census, withHold, heldGraph, ReaderDuty.seat, pinned,
                Replacement.reading, Replacement.staged, put, three, four, one, zero] at entry
  have safe : TrimSafe s c.cut := fun p pos hi reached =>
    trim_bound_safe r p pos (Nat.le_trans hi (Nat.le_of_eq (path c).releasedBound.symm))
      (closure_least seeds (fun _ _ h e => .edge h e) _ reached)
  exact Nat.le_antisymm (capped c (s := s) ⟨rfl, rfl, rfl⟩ rfl) (trim_bound_max c.applied safe)

/-- Monotone floors and bounds: predecessor, then `mid`, then the cut, in
either release order, with the graph floor moving from the predecessor to the cut. -/
theorem monotone :
    (census c).floor = c.prior ∧ trimBound (census c) = c.prior ∧
    trimBound (holdLeft c) = c.prior ∧ trimBound (oldLeft c) = c.mid ∧
    trimBound (vacated c) = c.cut ∧ (successor c).floor = c.cut ∧
    c.prior ≤ c.mid ∧ c.mid ≤ c.cut :=
  ⟨rfl, census_bound c, hold_left_bound c, old_left_bound c, vacated_bound c, rfl, c.early,
    Nat.le_of_lt c.advance⟩

theorem successor_inv : (successor c).inv := by
  have legal := (apply_sound (leave_hold c)).1
  have safe : TrimSafe (vacated c) c.cut :=
    (trim_bound_iff (s := vacated c) (through := c.cut) c.applied).mp
      (Nat.le_of_eq (vacated_bound c).symm)
  exact ⟨legal.1, fun p pos hi => safe p pos hi, legal.2.2⟩

/-- The successor census handed to 16, 17 and 19: exactly the recovery root and
the new reader survive, at floor and bound equal to the cut, under the successor writer's epoch. -/
theorem successor_live_iff (j : RootId) (r : Reclaim.Root) :
    (successor c).live j r ↔ (j = 0 ∧ r = basis c) ∨ (j = 4 ∧ r = newReader c) := by
  constructor
  · intro live
    by_cases zero : j = 0
    · subst j
      exact .inl ⟨rfl, (Option.some.inj live.1).symm⟩
    · by_cases four : j = 4
      · subst j
        exact .inr ⟨rfl, (Option.some.inj live.1).symm⟩
      · by_cases one : j = 1
        · subst j
          exact absurd live.2.2 (by intro h; cases h)
        · by_cases three : j = 3
          · subst j
            exact absurd live.2.2 (by intro h; cases h)
          · have entry := live.1
            simp [successor, vacated, oldLeft, census, withHold, heldGraph, ReaderDuty.seat,
              pinned, Replacement.reading, Replacement.staged, put, three, four, one, zero] at entry
  · rintro (⟨rfl, rfl⟩ | ⟨rfl, rfl⟩)
    · exact ⟨rfl, rfl, rfl⟩
    · exact ⟨rfl, rfl, rfl⟩

theorem successor_shape :
    (successor c).database = c.image.incarnation ∧ (successor c).head = c.head ∧
    (successor c).floor = c.cut ∧ (successor c).epoch = some c.writer ∧
    trimBound (successor c) = c.cut :=
  ⟨rfl, rfl, rfl, rfl, vacated_bound c⟩

/-- Past the cut the recovery basis vetoes every trim, whichever readers are
live. Only a further rotation, a later recovery root, lifts that veto. -/
theorem further (later : c.cut < c.head) : ¬ TrimSafe (successor c) (c.cut + 1) :=
  Reclaim.suffix_blocker (id := 0) (root := basis c) ⟨rfl, rfl, rfl⟩ rfl
    (Nat.lt_succ_self _) (Nat.succ_le_of_lt later)

/-! The delayed hold need not be released: it can lapse. Expiry ends the
hold's owner instead of spending its ID, and lifts its veto exactly as the
release does. -/

/-- The hold lapses after the old reader left. -/
def expired : Reclaim.State :=
  let s := oldLeft c
  { s with ended := put (.hold 3) (some .holdExpired) s.ended }

theorem expired_ended (o : Reclaim.Owner) (other : o ≠ .hold 3) :
    (expired c).ended o = (oldLeft c).ended o := by
  show put (Reclaim.Owner.hold 3) (some Reclaim.Reason.holdExpired) (oldLeft c).ended o = _
  simp only [put]
  rw [ite_eq_right other]

theorem expired_gone : (expired c).ended (.hold 3) = some .holdExpired := by
  simp [expired, put]

/-- Expiry is a step of any caller: ending an owner needs no writer epoch. -/
theorem expire_hold :
    Reclaim.apply (oldLeft c) none (.endOwner (.hold 3) .holdExpired) = .ok (expired c) :=
  ReaderDuty.end_owner (apply_sound (leave_old c)).1 rfl (fun _ bad => by cases bad)

/-- The expired census seeds nothing the released census does not. -/
theorem expired_seeds : Subset (expired c).seeds (vacated c).seeds := by
  intro x seed
  rcases seed with atHead | ⟨born, kept, producer, alloc, running⟩ | ⟨j, r, alive, target⟩
  · exact .inl atHead
  · exact .inr (.inl ⟨born, kept, producer, alloc,
      (expired_ended c (.session producer) (by simp)).symm.trans running⟩)
  · have off : (expired c).ended r.owner = none := alive.2.1
    by_cases three : j = 3
    · subst j
      have eq : hold c = r := Option.some.inj alive.1
      subst r
      rw [show (hold c).owner = .hold 3 from rfl, expired_gone] at off
      cases off
    · refine .inr (.inr ⟨j, r, ⟨alive.1, ?_, ?_⟩, target⟩)
      · by_cases same : r.owner = .hold 3
        · rw [same, expired_gone] at off
          cases off
        · exact (expired_ended c r.owner same).symm.trans off
      · show put 3 (some Reclaim.Reason.released) (oldLeft c).released j = none
        simp only [put]
        rw [ite_eq_right three]
        exact alive.2.2

/-- After expiry the bound is exactly the cut, as after the release. -/
theorem expired_bound : trimBound (expired c) = c.cut := by
  have reach : Subset (expired c).reach (vacated c).reach :=
    closure_mono (fun _ _ edge => edge) (expired_seeds c)
  have released : TrimSafe (vacated c) c.cut :=
    (trim_bound_iff (s := vacated c) (through := c.cut) c.applied).mp
      (Nat.le_of_eq (vacated_bound c).symm)
  have safe : TrimSafe (expired c) c.cut := fun p pos hi reached =>
    released p pos hi (reach _ reached)
  have kept : (expired c).live 0 (basis c) :=
    ⟨rfl, (expired_ended c (.recovery c.cut) (by simp)).trans rfl, rfl⟩
  exact Nat.le_antisymm (capped c kept rfl) (trim_bound_max c.applied safe)

/-- Expiry leaves the same live census as release: exactly the recovery
basis and the new reader. The hold's ID stays unspent, yet its owner has
ended, so neither that root nor any later retain by the hold can veto. -/
theorem expired_live_iff (j : RootId) (r : Reclaim.Root) :
    (expired c).live j r ↔ (j = 0 ∧ r = basis c) ∨ (j = 4 ∧ r = newReader c) := by
  constructor
  · intro alive
    have off : (expired c).ended r.owner = none := alive.2.1
    by_cases three : j = 3
    · subst j
      have eq : hold c = r := Option.some.inj alive.1
      subst r
      rw [show (hold c).owner = .hold 3 from rfl, expired_gone] at off
      cases off
    · refine (successor_live_iff c j r).mp ⟨alive.1, ?_, ?_⟩
      · by_cases same : r.owner = .hold 3
        · rw [same, expired_gone] at off
          cases off
        · exact (expired_ended c r.owner same).symm.trans off
      · show put 3 (some Reclaim.Reason.released) (oldLeft c).released j = none
        simp only [put]
        rw [ite_eq_right three]
        exact alive.2.2
  · rintro (⟨rfl, rfl⟩ | ⟨rfl, rfl⟩)
    · exact ⟨rfl, (expired_ended c (.recovery c.cut) (by simp)).trans rfl, rfl⟩
    · exact ⟨rfl, (expired_ended c (.session c.fresh) (by simp)).trans rfl, rfl⟩

/-- A delayed duplicate release of the lapsed hold is the identity step. -/
theorem expired_stale :
    Reclaim.apply (expired c) none (.release 1 .released) = .ok (expired c) :=
  ReaderDuty.stale_release (apply_sound (expire_hold c)).1 (.inr (by intro h; cases h))

/-- Released, lapsed and completed, the census keeps a complete recovery
root at the cut. Its target is known over the receipt's own graph, so a
caller derives the exact bound by `replacement_bound` rather than reading it. -/
theorem vacated_complete : ClosureComplete (vacated c) 0 c.cut :=
  ⟨⟨basis c, c.cut, ⟨rfl, rfl, rfl⟩, rfl, rfl,
    Replacement.recovery_known c.image c.cut c.head⟩⟩

theorem expired_complete : ClosureComplete (expired c) 0 c.cut :=
  ⟨⟨basis c, c.cut, (expired_live_iff c 0 (basis c)).mpr (.inl ⟨rfl, rfl⟩), rfl, rfl,
    Replacement.recovery_known c.image c.cut c.head⟩⟩

theorem successor_complete : ClosureComplete (successor c) 0 c.cut :=
  ⟨⟨basis c, c.cut, ⟨rfl, rfl, rfl⟩, rfl, rfl,
    Replacement.recovery_known c.image c.cut c.head⟩⟩

/-- Rights an observer holds in the census. -/
inductive Observer where
  | previous
  | history
  | current
  deriving DecidableEq

def Observer.id : Observer → RootId
  | .previous => 1
  | .history => 3
  | .current => 4

def Observer.root : Observer → Reclaim.Root
  | .previous => oldReader c
  | .history => hold c
  | .current => newReader c

def Observer.first : Observer → Nat
  | .previous => c.prior + 1
  | .history => c.mid + 1
  | .current => c.cut + 1

/-- Every observer is live at once with its own first readable position, each
vetoes trim past its predecessor, and only the current observer survives the
handover. -/
theorem observer_map (o : Observer) :
    (census c).live o.id (o.root c) ∧
    (o.root c).target.suffix = some (o.first c) ∧
    trimBound (census c) < o.first c ∧
    ((successor c).live o.id (o.root c) ↔ o = .current) := by
  have bound := census_bound c
  cases o
  · refine ⟨⟨rfl, rfl, rfl⟩, rfl, by rw [bound]; exact Nat.lt_succ_self _, fun live => ?_,
      fun h => by cases h⟩
    exact absurd live.2.2 (by intro h; cases h)
  · refine ⟨⟨rfl, rfl, rfl⟩, rfl, by rw [bound]; exact Nat.lt_succ_of_le c.early, fun live => ?_,
      fun h => by cases h⟩
    exact absurd live.2.2 (by intro h; cases h)
  · exact ⟨⟨rfl, rfl, rfl⟩, rfl, by rw [bound]; exact Nat.lt_succ_of_le (Nat.le_of_lt c.below),
      fun _ => rfl, fun _ => ⟨rfl, rfl, rfl⟩⟩

/-- Stale release: a delayed duplicate of either old release is the identity
step on the successor census. -/
theorem stale_releases :
    Reclaim.apply (successor c) none (.release 1 .released) = .ok (successor c) ∧
    Reclaim.apply (successor c) none (.release 3 .released) = .ok (successor c) :=
  ⟨ReaderDuty.stale_release (successor_inv c) (.inr (by intro h; cases h)),
    ReaderDuty.stale_release (successor_inv c) (.inr (by intro h; cases h))⟩

def rejoined : Reclaim.State :=
  let s := successor c
  { s with roots := put 5 (some ⟨.session c.image.incarnation, replayTarget c.cut⟩) s.roots }

/-- Separating history. The old session asks again: the delayed request for its
original offset is refused, a request at the cut under a new ID is admitted,
and the stale release of ID 1 then leaves that new root in force, which never
lets trim pass the cut. Release names an ID, never a session. -/
theorem rejoin :
    Reclaim.apply (successor c) none
        (.retain (.session c.image.incarnation) 5 (replayTarget c.prior)) = .error .belowFloor ∧
    Reclaim.apply (successor c) none
        (.retain (.session c.image.incarnation) 5 (replayTarget c.cut)) = .ok (rejoined c) ∧
    Reclaim.apply (rejoined c) none (.release 1 .released) = .ok (rejoined c) ∧
    ReaderDuty.Due (rejoined c) 5 c.image.incarnation c.cut ∧
    trimBound (rejoined c) ≤ c.cut := by
  have valid : (replayTarget c.cut).valid (successor c) := by
    refine ⟨?_, by simp [replayTarget], by simp [replayTarget]⟩
    intro p same
    have eq : c.cut + 1 = p := Option.some.inj same
    subst eq
    exact Nat.lt_succ_self _
  have enter : Reclaim.apply (successor c) none
      (.retain (.session c.image.incarnation) 5 (replayTarget c.cut)) = .ok (rejoined c) :=
    held_targets_admit (successor c) (.session c.image.incarnation) 5 (replayTarget c.cut) none
      (successor_inv c) rfl rfl rfl valid rfl (by intro bad; cases bad)
      (suffix_covered c ⟨rfl, rfl, rfl⟩)
  have due : ReaderDuty.Due (rejoined c) 5 c.image.incarnation c.cut := ⟨rfl, rfl, rfl⟩
  exact ⟨stale_reacquire (s := successor c) (after := c.prior) c.below
      c.image.incarnation 5 rfl rfl rfl, enter,
    ReaderDuty.stale_release (apply_sound enter).1 (.inr (by intro h; cases h)), due,
    capped c (s := rejoined c) ⟨rfl, rfl, rfl⟩ rfl⟩

def interrupted : Reclaim.State :=
  let s := successor c
  { s with ended := put (.session c.fresh) (some .sessionExpired) s.ended }

theorem interrupted_ended (o : Reclaim.Owner) (other : o ≠ .session c.fresh) :
    (interrupted c).ended o = (successor c).ended o := by
  show put (Reclaim.Owner.session c.fresh) (some Reclaim.Reason.sessionExpired)
    (successor c).ended o = _
  simp only [put]
  rw [ite_eq_right other]

/-- Interrupted reacquisition. The new session expires after enrolment. Its
reader stops counting, it cannot enrol again under any ID, and a successor
session can neither take over ID 4 nor the predecessor's old offset, but is
admitted at the cut under a fresh ID. -/
theorem interruption (next : Core.Incarnation) (distinct : next ≠ c.fresh) :
    Reclaim.apply (successor c) none (.endOwner (.session c.fresh) .sessionExpired) =
      .ok (interrupted c) ∧
    ¬ (interrupted c).live 4 (newReader c) ∧
    (interrupted c).live 0 (basis c) ∧
    Reclaim.apply (interrupted c) none (.retain (.session c.fresh) 6 (replayTarget c.cut)) =
      .error (.ended .sessionExpired) ∧
    Reclaim.apply (interrupted c) none (.retain (.session next) 4 (replayTarget c.cut)) =
      .error .reused ∧
    Reclaim.apply (interrupted c) none (.retain (.session next) 6 (replayTarget c.prior)) =
      .error .belowFloor ∧
    Reclaim.apply (interrupted c) none (.retain (.session next) 6 (replayTarget c.cut)) =
      .ok { interrupted c with
        roots := put 6 (some ⟨.session next, replayTarget c.cut⟩) (interrupted c).roots } := by
  have stop := ReaderDuty.end_session (epoch := none) (why := .sessionExpired)
    (successor_inv c) (show (successor c).ended (.session c.fresh) = none from rfl)
  have legal := (apply_sound stop).1
  have gone : (interrupted c).ended (.session c.fresh) = some .sessionExpired := by
    simp [interrupted, put]
  have active : (interrupted c).ended (.session next) = none :=
    (interrupted_ended c (.session next) (fun h => distinct (Reclaim.Owner.session.inj h))).trans rfl
  have kept : (interrupted c).live 0 (basis c) :=
    ⟨rfl, (interrupted_ended c (.recovery c.cut) (by simp)).trans rfl, rfl⟩
  have valid : (replayTarget c.cut).valid (interrupted c) := by
    refine ⟨?_, by simp [replayTarget], by simp [replayTarget]⟩
    intro p same
    have eq : c.cut + 1 = p := Option.some.inj same
    subst eq
    exact Nat.lt_succ_self _
  refine ⟨stop, ?_, kept, ReaderDuty.ended_refuses gone,
    ReaderDuty.reused_refuses active (by intro h; cases h),
    stale_reacquire (s := interrupted c) (after := c.prior) c.below next 6 active rfl rfl,
    held_targets_admit (interrupted c) (.session next) 6 (replayTarget c.cut) none legal
      active rfl rfl valid rfl (by intro bad; cases bad) (suffix_covered c kept)⟩
  intro live
  have off := live.2.1
  rw [show (newReader c).owner = .session c.fresh from rfl, gone] at off
  cases off

/-!
The replica offsets carry the same census, one slot per reader ID, starting
from the handoff's own waiting replica state. The old offset fences the gate
at the predecessor, the hold at `mid` after the old release, and the new reader
never below the cut. Authorization then refuses the old offset before
completion, and a successor slot enters at the cut.
-/
namespace Offsets

open ReplicaTrimAdmission

def slots : ReplicaTrimAdmission.State Nat :=
  setHold (setHold (Replacement.waiting c.prior c.cut) 3 (some c.mid)) 4 (some c.cut)

def slotsOld : ReplicaTrimAdmission.State Nat := setHold (slots c) 1 none

def slotsVacated : ReplicaTrimAdmission.State Nat := setHold (slotsOld c) 3 none

def authorizedSlots : ReplicaTrimAdmission.State Nat := { slotsVacated c with authorized := c.cut }

def completed : ReplicaTrimAdmission.State Nat :=
  { authorizedSlots c with floor := max c.prior c.cut }

theorem gate :
    ReplicaTrimAdmission.Reachable (slots c) ∧
    (∀ k, mayAuthorize (slots c) k ↔ k ≤ c.prior) ∧
    ReplicaTrimAdmission.Step (slots c) (slotsOld c) ∧
    (∀ k, mayAuthorize (slotsOld c) k ↔ k ≤ c.mid) ∧
    ReplicaTrimAdmission.Step (slotsOld c) (slotsVacated c) ∧
    (∀ k, mayAuthorize (slotsVacated c) k ↔ k ≤ c.cut) ∧
    ReplicaTrimAdmission.Step (slotsVacated c) (authorizedSlots c) ∧
    ¬ mayAcquire (authorizedSlots c) c.prior ∧
    ReplicaTrimAdmission.Step (authorizedSlots c) (completed c) ∧
    (completed c).floor = c.cut ∧
    ReplicaTrimAdmission.Reachable (setHold (completed c) 6 (some c.cut)) := by
  have early := c.early
  have advance := c.advance
  have three : ReplicaTrimAdmission.Reachable
      (setHold (Replacement.waiting c.prior c.cut) 3 (some c.mid)) :=
    (path c).handoff.waitingReach.next
      (.acquire _ 3 c.mid rfl (Nat.le_of_lt c.advance) c.early)
  have all : ReplicaTrimAdmission.Reachable (slots c) :=
    three.next (.acquire _ 4 c.cut rfl (Nat.le_refl _) (Nat.le_of_lt c.below))
  have slotsIff : ∀ k, mayAuthorize (slots c) k ↔ k ≤ c.prior := by
    intro k
    refine ⟨fun h => h 1 c.prior rfl, fun hk j n live => ?_⟩
    by_cases four : j = 4
    · subst j
      have eq : c.cut = n := Option.some.inj live
      omega
    · by_cases three : j = 3
      · subst j
        have eq : c.mid = n := Option.some.inj live
        omega
      · by_cases one : j = 1
        · subst j
          have eq : c.prior = n := Option.some.inj live
          omega
        · simp [slots, Replacement.waiting, Replacement.predecessor, setHold, four, three, one]
            at live
  have oldIff : ∀ k, mayAuthorize (slotsOld c) k ↔ k ≤ c.mid := by
    intro k
    refine ⟨fun h => h 3 c.mid rfl, fun hk j n live => ?_⟩
    by_cases four : j = 4
    · subst j
      have eq : c.cut = n := Option.some.inj live
      omega
    · by_cases three : j = 3
      · subst j
        have eq : c.mid = n := Option.some.inj live
        omega
      · by_cases one : j = 1
        · subst j
          cases live
        · simp [slotsOld, slots, Replacement.waiting, Replacement.predecessor, setHold, four,
            three, one] at live
  have vacatedIff : ∀ k, mayAuthorize (slotsVacated c) k ↔ k ≤ c.cut := by
    intro k
    refine ⟨fun h => h 4 c.cut rfl, fun hk j n live => ?_⟩
    by_cases four : j = 4
    · subst j
      have eq : c.cut = n := Option.some.inj live
      omega
    · by_cases three : j = 3
      · subst j
        cases live
      · by_cases one : j = 1
        · subst j
          cases live
        · simp [slotsVacated, slotsOld, slots, Replacement.waiting, Replacement.predecessor,
            setHold, four, three, one] at live
  have auth : ReplicaTrimAdmission.Step (slotsVacated c) (authorizedSlots c) :=
    .authorize _ c.cut (Nat.le_of_lt c.below) (Nat.le_refl _)
      ((vacatedIff c.cut).mpr (Nat.le_refl _))
  have done : ReplicaTrimAdmission.Step (authorizedSlots c) (completed c) :=
    .complete _ c.cut (Nat.le_refl _)
  have finished : ReplicaTrimAdmission.Reachable (completed c) :=
    (((all.next (.release _ 1)).next (.release _ 3)).next auth).next done
  refine ⟨all, slotsIff, .release _ 1, oldIff, .release _ 3, vacatedIff, auth,
    fun h => Nat.not_le_of_lt c.below h, done, Nat.max_eq_right (Nat.le_of_lt c.below), ?_⟩
  exact finished.next (.acquire _ 6 c.cut rfl (Nat.le_refl _) (Nat.le_refl _))

end Offsets

end

#print axioms capped
#print axioms stale_grant
#print axioms enter_hold
#print axioms enter_new
#print axioms census_bound
#print axioms leave_old_second
#print axioms hold_left_bound
#print axioms old_left_bound
#print axioms vacated_bound
#print axioms monotone
#print axioms successor_live_iff
#print axioms successor_shape
#print axioms further
#print axioms observer_map
#print axioms stale_releases
#print axioms rejoin
#print axioms interruption
#print axioms expire_hold
#print axioms expired_bound
#print axioms expired_live_iff
#print axioms expired_stale
#print axioms vacated_complete
#print axioms expired_complete
#print axioms successor_complete
#print axioms Offsets.gate

end RTDB.System.Multi.ReaderCensus
