set_option linter.unusedVariables false

/-!
Root-object retention under the ordered ranking, and the customer campaign's release of its first image.

Production correspondence.
`rust/crates/reclaim/src/kernel_step.rs` and `rust/crates/reclaim/src/removal.rs` `rank_root_objects`, called by
`rust/crates/erasure/src/passes/collection/root_objects.rs` `retire_root_objects`.
- `Entry` is one element of the ordered listing that `rank_root_objects` sorts by `(through, epoch, key)`:
  `point` is `RootPoint`, `published` is the `is_published` projection (registry or checked head root),
  `holds` is `RootHolds`, and `through` with `replacement` is the `object_at` triple.
- `latestBefore` is `latest_publication`, `window` is `published_roots` (`PublishedRoots`, with the failover
  `previous` set to the immediate predecessor index when only one publication survives), `covered` is
  `below_restorable`/`covered_by`, `candidate` and `anchor` are `restore_anchor`/`latest_anchor`,
  `restoreTime` is `root_restore_time`, `replaced` is the `superseded` test, `verdict` is `rank_root` clause for clause (as `verdict`),
  `mayRetire` is the Verus `root_may_retire`, and `rank` is `rank_roots`.
- `Floor.time` is `root_restore_time` of the committed annex, the folded read floor, the newest publication time, the
  unpinned window and the newest publication's reader lease floor; `Floor.pin` is the minimum live pin and
  `Floor.hold` the live scoped hold floor, both judged against the collector's keeper witness.

Laws.
- `retire_iff`: the ordered verdict is `Delete` exactly when the order-free criterion `mayRetire` holds,
  so the reason precedence never changes the permission bit.
- `newest_kept`, `previous_kept`, `anchor_kept`, `uncovered_kept`: the newest publication, the failover window from the
  predecessor, the maximal restore basis and every root above the folded floor survive unless superseded by a checked
  replacement or withheld by a final retirement with a checked ending.
- `independent_kept` (and `fork_kept`): a registered, fork-edge, birth, pinned or claimed root survives every policy,
  including a withheld or replaced one.
- `released`: the positive converse: outside the failover window, below the anchor, covered and unheld is `Delete`.
- `scanDown_sound`, `scanDown_complete`, `anchor_maximal`: the anchor is a candidate and every candidate at or below
  the newest publication lies at or below it.
- `restoreTime_le_lease`, `restoreTime_le_annex`, `restoreTime_mono_lease`: the restore time is a minimum; raising
  only the reader lease floor never lowers it.

Campaign (`Campaign`).
`first` is the installed first image, `second` the distinct second authenticated image through D, and `successor`
the first publication of the rotated writer.
Coordinates are stand-ins that preserve only the order the ranking reads (positions 3 < 9 < 12, times 30 < 90 < 120,
folded floor 120, annex 200); lanes 10/25 bind the actual image coordinates and lane 12 the reader lease release.
- `Campaign.rotated_keeps_first`: with only the second image published after rotation, the first image is the
  failover predecessor (`PreviousRoot`), whatever the readers do.
- `Campaign.lease_keeps_first`: after the successor publishes, a reader lease floor at 30 (12's unreleased reader)
  makes the first image the maximal restore basis (`RestorableFloor`).
- `Campaign.released_first`: after 12's release raises the lease floor to 150, the restore time is the folded floor
  120, the successor is the anchor and the first image is `Delete`; the second stays `PreviousRoot`.
- Separators, each changing one premise of `released_first`: `pin_keeps_first` (a live pin at 30),
  `fork_keeps_first` (a fork edge names the first image), `no_rotation_keeps_first` (12 released, but the successor never
  published) and `replacement_releases_first` (no successor publication, but a checked pruned basis through the second
  image supersedes the first, the only alternative to the extra rotation).

Premises (external, not theorems here).
- The listing is complete and its projections are taken from one registry, lineage and claim read
  (`RootInventory::read`); `retire_root_objects` re-reads the register, claims and lineage before each deletion and
  stops or skips on any change, which this model does not represent.
- `replacement` is only constructed when `replacement_version` admits the raise against the annex, pins and holds, the
  newest root serves the pruned floor and the floor seal is archived.
  `replacement_version` does not take the reader lease floor; `spec/reclamation.allium` `CollectBelowARaisedFloor`
  requires the replacement's own reader lease to reach the requested time, which this model takes as given.
- Why failover needs the predecessor is a design rule of `published_roots`, not derived here.
-/

namespace RTDB.Reclaim.RootRetention

/-- `RootPoint`. -/
structure Point where
  birthOrEmpty : Bool
  version : Option Nat
  time : Option Int
  deriving DecidableEq, Repr

/-- `RestoreFloor`. -/
structure Floor where
  version : Nat
  time : Option Int
  pin : Option Int
  hold : Option Int
  deriving DecidableEq, Repr

/-- `RootHolds`. -/
structure Holds where
  registered : Bool := false
  fork : Bool := false
  birth : Bool := false
  pinned : Bool := false
  claimed : Bool := false
  deriving DecidableEq, Repr

/-- `Replacement`, already specialized to one entry (`materialized_birth` compares the entry's key). -/
structure Replacement where
  through : Nat
  materializedBirth : Bool
  deriving DecidableEq, Repr

/-- One element of the ordered listing. -/
structure Entry where
  point : Point
  published : Bool
  holds : Holds := {}
  through : Nat
  replacement : Option Replacement := none
  deriving DecidableEq, Repr

/-- `RootDecision`. -/
inductive Decision where
  | newestRoot
  | previousRoot
  | aboveNewestRoot
  | registeredRoot
  | forkEdge
  | birthReference
  | pinned
  | liveClaim
  | restorableFloor
  | scopedHold
  | delete
  deriving DecidableEq, Repr

/-- `PublishedRoots`. -/
structure Window where
  oldest : Nat
  newest : Nat
  previous : Option Nat
  deriving DecidableEq, Repr

/-- `RootRetention`. -/
structure Policy where
  published : Option Window
  anchor : Option Nat
  floor : Floor
  withheld : Bool
  deriving DecidableEq, Repr

abbrev Listing := List Entry

def entryAt (l : Listing) (i : Nat) : Option Entry := l[i]?

def publishedAt (l : Listing) (i : Nat) : Bool :=
  match entryAt l i with
  | some e => e.published
  | none => false

/-- `latest_publication`: the last publication strictly below `stop`. -/
def latestBefore (pub : Nat → Bool) : Nat → Option Nat
  | 0 => none
  | n + 1 => if pub n then some n else latestBefore pub n

/-- The first publication at or above `i`, bounded by `newest`. -/
def oldestFrom (pub : Nat → Bool) (newest : Nat) : Nat → Nat → Nat
  | i, 0 => i
  | i, fuel + 1 => if decide (i < newest) && !pub i then oldestFrom pub newest (i + 1) fuel else i

/-- `published_roots`. -/
def window (l : Listing) : Option Window :=
  match latestBefore (publishedAt l) l.length with
  | none => none
  | some newest =>
    let previous := match latestBefore (publishedAt l) newest with
      | some at_ => some at_
      | none => if newest = 0 then none else some (newest - 1)
    some { oldest := oldestFrom (publishedAt l) newest 0 newest, newest := newest, previous := previous }

def timeCovered (time bound : Option Int) : Bool :=
  match bound with
  | none => true
  | some limit =>
    match time with
    | some t => decide (t ≤ limit)
    | none => false

/-- `below_restorable` / `covered_by`. -/
def covered (p : Point) (f : Floor) : Bool :=
  p.birthOrEmpty ||
    ((match p.version with
      | some v => decide (v ≤ f.version)
      | none => false)
     && timeCovered p.time f.time && timeCovered p.time f.pin && timeCovered p.time f.hold)

/-- `candidate`: a usable restore basis at or below the newest publication. -/
def candidate (l : Listing) (w : Window) (f : Floor) (i : Nat) : Bool :=
  match entryAt l i with
  | none => false
  | some e =>
    decide (i ≤ w.newest) && covered e.point f
      && (e.point.birthOrEmpty || e.published || (decide (i < w.oldest) && !e.holds.claimed))

/-- The downward scan of `restore_anchor`. -/
def scanDown (ok : Nat → Bool) : Nat → Option Nat
  | 0 => if ok 0 then some 0 else none
  | n + 1 => if ok (n + 1) then some (n + 1) else scanDown ok n

def anchor (l : Listing) (w : Window) (f : Floor) : Option Nat :=
  scanDown (candidate l w f) w.newest

/-- `own_roots_withheld`. -/
def withholds (finalRetirement checkedEnding : Bool) : Bool := finalRetirement && checkedEnding

/-- The policy `rank_roots` selects. -/
def policyOf (l : Listing) (f : Floor) (finalRetirement checkedEnding : Bool) : Policy :=
  let published := window l
  { published := published,
    anchor := (match published with
      | none => none
      | some w => anchor l w f),
    floor := f,
    withheld := withholds finalRetirement checkedEnding }

/-- The `superseded` test of `rank_root`. -/
def replaced (e : Entry) : Bool :=
  match e.replacement with
  | none => false
  | some r => if e.point.birthOrEmpty then r.materializedBirth else decide (e.through < r.through)

def independent (h : Holds) : Bool :=
  h.registered || h.fork || h.birth || h.pinned || h.claimed

def inWindow (w : Window) (i : Nat) : Bool :=
  match w.previous with
  | some p => decide (p ≤ i)
  | none => false

def isAnchor (pol : Policy) (i : Nat) : Bool :=
  match pol.anchor with
  | some a => decide (a = i)
  | none => false

def aboveHold (p : Point) (f : Floor) : Bool :=
  match p.time, f.hold with
  | some t, some h => decide (h < t)
  | _, _ => false

def abovePin (p : Point) (f : Floor) : Bool :=
  match p.time, f.pin with
  | some t, some q => decide (q < t)
  | _, _ => false

/-- The independent custody arm of `rank_root`. -/
def custody (pol : Policy) (i : Nat) (e : Entry) : Decision :=
  if e.holds.registered then .registeredRoot
  else if e.holds.fork then .forkEdge
  else if e.holds.birth then .birthReference
  else if e.holds.pinned then .pinned
  else if e.holds.claimed then .liveClaim
  else if !pol.withheld && !replaced e then
    if isAnchor pol i then .restorableFloor
    else if !covered e.point pol.floor then
      if aboveHold e.point pol.floor then .scopedHold
      else if abovePin e.point pol.floor then .pinned
      else .restorableFloor
    else .delete
  else .delete

/-- `rank_root`, clause for clause. -/
def verdict (pol : Policy) (i : Nat) (e : Entry) : Decision :=
  if pol.withheld then custody pol i e
  else
    match pol.published with
    | none => .aboveNewestRoot
    | some w =>
      if w.newest ≤ i then (if i = w.newest then .newestRoot else .aboveNewestRoot)
      else if !replaced e && inWindow w i then .previousRoot
      else custody pol i e

/-- The Verus `root_may_retire`. -/
def mayRetire (pol : Policy) (i : Nat) (e : Entry) : Bool :=
  !independent e.holds &&
    (pol.withheld ||
      match pol.published with
      | none => false
      | some w => decide (i < w.newest) &&
          (replaced e || (!inWindow w i && !isAnchor pol i && covered e.point pol.floor)))

/-- `rank_roots`. -/
def rank (l : Listing) (f : Floor) (finalRetirement checkedEnding : Bool) : List Decision :=
  let pol := policyOf l f finalRetirement checkedEnding
  (List.range l.length).filterMap fun i => (entryAt l i).map (verdict pol i)

/-- `i64::MIN`, the restore time without a committed annex. -/
def minTime : Int := -9223372036854775808

/-- `root_restore_time`; the window width is taken already clamped to `i64::MAX`. -/
def restoreTime (annex : Option Int) (folded published : Int) (window : Option Int) (lease : Int) : Int :=
  let unpinned := match window with
    | none => folded
    | some width => max folded (published - width)
  min (min (annex.getD minTime) unpinned) lease

/-! ### The ordered verdict and the order-free criterion -/

theorem custody_delete_iff (pol : Policy) (i : Nat) (e : Entry) :
    custody pol i e = .delete ↔
      (independent e.holds = false ∧
        (pol.withheld = true ∨ replaced e = true ∨ (isAnchor pol i = false ∧ covered e.point pol.floor = true))) := by
  unfold custody independent
  cases hr : e.holds.registered <;> cases hf : e.holds.fork <;> cases hb : e.holds.birth <;>
    cases hp : e.holds.pinned <;> cases hc : e.holds.claimed <;>
    cases hw : pol.withheld <;> cases hx : replaced e <;> cases ha : isAnchor pol i <;>
    cases hv : covered e.point pol.floor <;> cases hh : aboveHold e.point pol.floor <;>
    cases hq : abovePin e.point pol.floor <;> simp

/-- The failover arm of `rank_root` passes to custody exactly when the entry is superseded or outside the window. -/
theorem window_delete_iff (c : Bool) (x : Decision) :
    ((if c = true then Decision.previousRoot else x) = .delete) ↔ (c = false ∧ x = .delete) := by
  cases c <;> simp

theorem retire_iff (pol : Policy) (i : Nat) (e : Entry) :
    verdict pol i e = .delete ↔ mayRetire pol i e = true := by
  unfold verdict mayRetire
  cases hw : pol.withheld
  · rw [if_neg Bool.false_ne_true]
    cases hpub : pol.published with
    | none => simp
    | some w =>
      dsimp only
      by_cases hn : w.newest ≤ i
      · have hlt : ¬ i < w.newest := Nat.not_lt.mpr hn
        rw [if_pos hn]
        split <;> simp [hlt]
      · have hlt : i < w.newest := Nat.lt_of_not_le hn
        rw [if_neg hn, window_delete_iff, custody_delete_iff, hw]
        cases hx : replaced e <;> cases hwin : inWindow w i <;> cases ha : isAnchor pol i <;>
          cases hv : covered e.point pol.floor <;> cases hi : independent e.holds <;> simp [hlt]
  · rw [if_pos (rfl : true = true), custody_delete_iff, hw]
    cases hi : independent e.holds <;> simp

theorem newest_kept (pol : Policy) (w : Window) (e : Entry)
    (hw : pol.withheld = false) (hp : pol.published = some w) :
    verdict pol w.newest e ≠ .delete := by
  rw [Ne, retire_iff]
  simp [mayRetire, hw, hp]

theorem previous_kept (pol : Policy) (w : Window) (i p : Nat) (e : Entry)
    (hw : pol.withheld = false) (hp : pol.published = some w) (hprev : w.previous = some p) (hle : p ≤ i)
    (hx : replaced e = false) :
    verdict pol i e ≠ .delete := by
  rw [Ne, retire_iff]
  simp [mayRetire, hw, hp, hx, inWindow, hprev, hle]

theorem anchor_kept (pol : Policy) (i : Nat) (e : Entry)
    (hw : pol.withheld = false) (ha : pol.anchor = some i) (hx : replaced e = false) :
    verdict pol i e ≠ .delete := by
  rw [Ne, retire_iff]
  cases hp : pol.published <;> simp [mayRetire, hw, hp, hx, isAnchor, ha]

theorem uncovered_kept (pol : Policy) (i : Nat) (e : Entry)
    (hw : pol.withheld = false) (hv : covered e.point pol.floor = false) (hx : replaced e = false) :
    verdict pol i e ≠ .delete := by
  rw [Ne, retire_iff]
  cases hp : pol.published <;> simp [mayRetire, hw, hp, hx, hv]

theorem independent_kept (pol : Policy) (i : Nat) (e : Entry) (h : independent e.holds = true) :
    verdict pol i e ≠ .delete := by
  rw [Ne, retire_iff]
  simp [mayRetire, h]

theorem fork_kept (pol : Policy) (i : Nat) (e : Entry) (h : e.holds.fork = true) :
    verdict pol i e ≠ .delete :=
  independent_kept pol i e (by simp [independent, h])

theorem released (pol : Policy) (w : Window) (i : Nat) (e : Entry)
    (hw : pol.withheld = false) (hp : pol.published = some w) (hlt : i < w.newest)
    (hwin : inWindow w i = false) (ha : isAnchor pol i = false)
    (hv : covered e.point pol.floor = true) (hi : independent e.holds = false) :
    verdict pol i e = .delete := by
  rw [retire_iff]
  simp [mayRetire, hw, hp, hlt, hwin, ha, hv, hi]

/-! ### The maximal restore basis -/

theorem scanDown_sound (ok : Nat → Bool) :
    ∀ (n a : Nat), scanDown ok n = some a →
      ok a = true ∧ a ≤ n ∧ ∀ j, a < j → j ≤ n → ok j = false
  | 0, a, h => by
    unfold scanDown at h
    by_cases h0 : ok 0 = true
    · rw [if_pos h0] at h
      cases h
      exact ⟨h0, Nat.le_refl 0, fun j hj hle => absurd (Nat.lt_of_lt_of_le hj hle) (Nat.lt_irrefl 0)⟩
    · rw [if_neg h0] at h
      cases h
  | n + 1, a, h => by
    unfold scanDown at h
    by_cases hn : ok (n + 1) = true
    · rw [if_pos hn] at h
      cases h
      exact ⟨hn, Nat.le_refl _, fun j hj hle => absurd (Nat.lt_of_lt_of_le hj hle) (Nat.lt_irrefl _)⟩
    · rw [if_neg hn] at h
      obtain ⟨ha, hle, hmax⟩ := scanDown_sound ok n a h
      refine ⟨ha, Nat.le_succ_of_le hle, fun j hj hjle => ?_⟩
      by_cases hjn : j = n + 1
      · subst hjn
        exact Bool.eq_false_iff.mpr hn
      · exact hmax j hj (by omega)

theorem scanDown_complete (ok : Nat → Bool) :
    ∀ (n j : Nat), ok j = true → j ≤ n → ∃ a, scanDown ok n = some a ∧ j ≤ a
  | 0, j, hj, hle => by
    have : j = 0 := Nat.le_zero.mp hle
    subst this
    exact ⟨0, by simp [scanDown, hj], Nat.le_refl 0⟩
  | n + 1, j, hj, hle => by
    by_cases hn : ok (n + 1) = true
    · exact ⟨n + 1, by simp [scanDown, hn], hle⟩
    · have hjn : j ≠ n + 1 := fun h => hn (h ▸ hj)
      obtain ⟨a, ha, hja⟩ := scanDown_complete ok n j hj (by omega)
      exact ⟨a, by simp [scanDown, hn, ha], hja⟩

/-- The anchor is a candidate, and every candidate at or below the newest publication lies at or below it. -/
theorem anchor_maximal (l : Listing) (w : Window) (f : Floor) :
    (∀ a, anchor l w f = some a → candidate l w f a = true) ∧
    (∀ j, candidate l w f j = true → j ≤ w.newest → ∃ a, anchor l w f = some a ∧ j ≤ a) :=
  ⟨fun a h => (scanDown_sound _ _ a h).1, fun j hj hle => scanDown_complete _ _ j hj hle⟩

/-! ### Lease minima -/

theorem restoreTime_le_lease (annex : Option Int) (folded published : Int) (window : Option Int) (lease : Int) :
    restoreTime annex folded published window lease ≤ lease := by
  unfold restoreTime
  dsimp only
  exact Int.min_le_right _ _

theorem restoreTime_le_annex (t folded published : Int) (window : Option Int) (lease : Int) :
    restoreTime (some t) folded published window lease ≤ t := by
  unfold restoreTime
  dsimp only
  exact Int.le_trans (Int.min_le_left _ _) (Int.min_le_left _ _)

theorem restoreTime_mono_lease (annex : Option Int) (folded published : Int) (window : Option Int)
    {lease lease' : Int} (h : lease ≤ lease') :
    restoreTime annex folded published window lease ≤ restoreTime annex folded published window lease' := by
  unfold restoreTime
  simp only [Int.min_def, Int.max_def]
  repeat' split
  all_goals omega

/-! ### The customer campaign -/

namespace Campaign

def first : Entry :=
  { point := { birthOrEmpty := false, version := some 3, time := some 30 }, published := true, through := 3 }

def second : Entry :=
  { point := { birthOrEmpty := false, version := some 9, time := some 90 }, published := true, through := 9 }

def successor : Entry :=
  { point := { birthOrEmpty := false, version := some 12, time := some 120 }, published := true, through := 12 }

/-- The restore floor of one collector pass: position 12, annex 200, folded floor 120, no unpinned window. -/
def floor (lease : Int) (pin : Option Int) : Floor :=
  { version := 12, time := some (restoreTime (some 200) 120 120 none lease), pin, hold := none }

/-- 12's reader before release holds the lease floor at 30; the release raises it to 150. -/
def held : Int := 30
def releasedLease : Int := 150

theorem rotated_keeps_first (lease : Int) (pin : Option Int) :
    (rank [first, second] (floor lease pin) false false).head? = some .previousRoot := by
  rfl

theorem lease_keeps_first :
    rank [first, second, successor] (floor held none) false false =
      [.restorableFloor, .previousRoot, .newestRoot] := by
  decide

theorem released_first :
    rank [first, second, successor] (floor releasedLease none) false false =
      [.delete, .previousRoot, .newestRoot] := by
  decide

theorem pin_keeps_first :
    rank [first, second, successor] (floor releasedLease (some 30)) false false =
      [.restorableFloor, .previousRoot, .newestRoot] := by
  decide

theorem fork_keeps_first :
    rank [{ first with holds := { fork := true } }, second, successor] (floor releasedLease none) false false =
      [.forkEdge, .previousRoot, .newestRoot] := by
  decide

theorem no_rotation_keeps_first :
    rank [first, second] (floor releasedLease none) false false = [.previousRoot, .newestRoot] := by
  decide

/-- A checked pruned basis through the second image (`RetainedRootReplacement { through: 9 }`). -/
def basis : Option Replacement := some { through := 9, materializedBirth := false }

theorem replacement_releases_first :
    rank [{ first with replacement := basis }, { second with replacement := basis }]
      (floor releasedLease none) false false = [.delete, .newestRoot] := by
  decide

end Campaign

end RTDB.Reclaim.RootRetention
