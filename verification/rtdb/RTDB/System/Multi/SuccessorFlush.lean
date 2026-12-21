import RTDB.System.Multi.FreshFlush
import RTDB.System.Multi.NativeSegment

set_option autoImplicit false

/-!
Successor flush and settlement at an arbitrary predecessor end.

A successor opens on a segment continuing a sealed predecessor whose physical end is `n`.
Its boundary occupies `n+1` and leaves a pending boundary cut through `n`.
A claim follows at `n+2`, then `k` decisions at `n+3 … n+k+2`.
The writer cannot emit Own while the boundary is pending (`W.onFlush`, `begin_cut` resuming through `flush_start`).
Settlement lands the boundary root with two tables, a publication at `n+k+5` and its coverage at `n+k+6`.
Only then does Own freeze the last decision, at `n+k+7` through `n+k+6`.
Its own two tables, publication and coverage end at `n+k+11`.
Every position here is computed from the replayed fold, never fixed in advance.
The head-30 schedule of the numbered notes history (`k = 1`) and the customer successor at 3 are instances.
This is replay metadata, conditional on authenticated root identities and file contents.
-/

namespace RTDB.System.Multi.SuccessorFlush

open Schedule
open _root_.RTDB.Writer.RootLife (acceptsCoverage)

/-- Decisions ordered one after another, each at the next position. -/
def decided (rs : RS) : List Decision → RS
  | [] => rs
  | d :: ds => decided (absorb rs (.tx d)) ds

theorem decided_lsn (rs : RS) (ds : List Decision) :
    (decided rs ds).lsn = rs.lsn + ds.length := by
  induction ds generalizing rs with
  | nil => rfl
  | cons d ds ih =>
    have step := ih (rs := absorb rs (.tx d))
    have one : (absorb rs (.tx d)).lsn = rs.lsn + 1 := rfl
    change (decided (absorb rs (.tx d)) ds).lsn = rs.lsn + (ds.length + 1)
    omega

theorem decided_cut (rs : RS) (ds : List Decision) : (decided rs ds).cut = rs.cut := by
  induction ds generalizing rs with
  | nil => rfl
  | cons d ds ih => exact ih (rs := absorb rs (.tx d))

theorem decided_owed (rs : RS) (ds : List Decision) : (decided rs ds).owed = rs.owed := by
  induction ds generalizing rs with
  | nil => rfl
  | cons d ds ih => exact ih (rs := absorb rs (.tx d))

theorem decided_dirty (rs : RS) (ds : List Decision) (dirty : rs.dirty = true) :
    (decided rs ds).dirty = true := by
  induction ds generalizing rs with
  | nil => exact dirty
  | cons d ds ih => exact ih (rs := absorb rs (.tx d)) rfl

theorem decided_good {rs : RS} (good : Good rs) (ds : List Decision) : Good (decided rs ds) := by
  induction ds generalizing rs with
  | nil => exact good
  | cons d ds ih => exact ih (rs := absorb rs (.tx d)) (good_tx good d)

theorem decided_append (rs : RS) (xs ys : List Decision) :
    decided rs (xs ++ ys) = decided (decided rs xs) ys := by
  induction xs generalizing rs with
  | nil => rfl
  | cons x xs ih => exact ih (rs := absorb rs (.tx x))

theorem decided_replay {base rs : RS} {log : List Entry} (trace : replay verify base log = some rs)
    (seat : rs.owed = false) (ds : List Decision) :
    replay verify base (log ++ ds.map Entry.tx) = some (decided rs ds) := by
  induction ds generalizing rs log with
  | nil =>
    rw [List.map_nil, List.append_nil]
    exact trace
  | cons d ds ih =>
    have one := replay_snoc (e := .tx d) trace (verify_tx seat d)
    have rest := ih (rs := absorb rs (.tx d)) (log := log ++ [.tx d]) one seat
    have eq : log ++ (d :: ds).map Entry.tx = (log ++ [.tx d]) ++ ds.map Entry.tx := by simp
    rw [eq]
    exact rest

/-- The successor's boundary and claim on top of the predecessor fold. -/
def claimed (rs : RS) (time : Nat) := absorb (absorb rs .boundary) (.tx (.at .claim time))

/-- Boundary, claim and the decisions ordered before settlement. -/
def applied (rs : RS) (time : Nat) (apps : List Decision) := decided (claimed rs time) apps

theorem applied_lsn (rs : RS) (time : Nat) (apps : List Decision) :
    (applied rs time apps).lsn = rs.lsn + apps.length + 2 := by
  have step := decided_lsn (claimed rs time) apps
  have two : (claimed rs time).lsn = rs.lsn + 2 := rfl
  change (decided (claimed rs time) apps).lsn = _
  omega

theorem applied_cut (rs : RS) (time : Nat) (apps : List Decision) :
    (applied rs time apps).cut = some ⟨rs.lsn, rs.stamp, true⟩ :=
  (decided_cut (claimed rs time) apps).trans rfl

theorem applied_owed (rs : RS) (time : Nat) (apps : List Decision) :
    (applied rs time apps).owed = false :=
  (decided_owed (claimed rs time) apps).trans rfl

theorem applied_dirty (rs : RS) (time : Nat) (apps : List Decision) :
    (applied rs time apps).dirty = true :=
  decided_dirty (claimed rs time) apps rfl

theorem applied_good {rs : RS} (time : Nat) (apps : List Decision) (good : Good rs) :
    Good (applied rs time apps) :=
  decided_good (good_tx (good_boundary good) (.at .claim time)) apps

theorem applied_replay (rs : RS) (time : Nat) (apps : List Decision) :
    replay verify rs ([.boundary, .tx (.at .claim time)] ++ apps.map Entry.tx) =
      some (applied rs time apps) :=
  decided_replay (rfl : replay verify rs [.boundary, .tx (.at .claim time)] = some (claimed rs time))
    rfl apps

/-- The two table files a cut lands before its publication. -/
def tables (rs : RS) := absorb (absorb rs (.file .material)) (.file .receipts)

/-- The four records that land a pending cut: two tables, the publication and its cover. -/
def landing (rs : RS) (c : Cut) : List Entry :=
  [.file .material, .file .receipts, .publish ((tables rs).fresh c), .beacon]

/-- The fold after `landing`. -/
def landed (rs : RS) (c : Cut) :=
  absorb (absorb (tables rs) (.publish ((tables rs).fresh c))) .beacon

/-- Publish the predecessor boundary even though later records have arrived.
Only the next snapshot can contain the decisions. -/
def released (rs : RS) (time : Nat) (apps : List Decision) :=
  landed (applied rs time apps) ⟨rs.lsn, rs.stamp, true⟩

theorem released_lsn (rs : RS) (time : Nat) (apps : List Decision) :
    (released rs time apps).lsn = rs.lsn + apps.length + 6 := by
  have step := applied_lsn rs time apps
  change (applied rs time apps).lsn + 4 = _
  omega

/-- The settled successor schedule: opening, decisions, settlement of the boundary, Own and its landing. -/
def schedule (rs : RS) (claimTime : Nat) (apps : List Decision) : List Entry :=
  let r := released rs claimTime apps
  [.boundary, .tx (.at .claim claimTime)] ++ apps.map Entry.tx ++
    landing (applied rs claimTime apps) ⟨rs.lsn, rs.stamp, true⟩ ++
    [.cut] ++ landing (absorb r .cut) ⟨r.lsn, r.stamp, false⟩

private theorem land {base rs : RS} {log : List Entry} {c : Cut}
    (trace : replay verify base log = some rs) (good : Good rs)
    (openSeat : rs.owed = false) (pending : rs.cut = some c) (digest : Nat) :
    replay verify base (log ++ landing rs c) = some (landed rs c) ∧
    Good (landed rs c) ∧ (landed rs c).cut = none ∧
    acceptsCoverage ⟨c.through, digest⟩ (rs.lsn + 3) (rs.lsn + 4)
      ⟨c.through, digest⟩ (rs.lsn + 3) = true := by
  let r := tables rs
  have one := good_control (e := .file .material) good (.inr (.inr ⟨_, rfl⟩))
  have g : Good r := good_control (e := .file .receipts) one (.inr (.inr ⟨_, rfl⟩))
  have clear : r.owed = false := openSeat
  have cut : r.cut = some c := pending
  have ok := verify_named g cut clear Named.fresh
  have hit := pending_named g cut Named.fresh
  have accepted : r.accepts (r.fresh c) = true := by
    change (!r.owed && r.accepts (r.fresh c)) = true at ok
    rw [clear] at ok
    exact ok
  have a := replay_snoc (e := .file .material) trace (by simp [verify, verifyWith, openSeat])
  have b := replay_snoc (e := .file .receipts) a (by simp [verify, verifyWith, absorb, openSeat])
  have pub := replay_snoc (e := .publish (r.fresh c)) b ok
  have done := replay_snoc (e := .beacon) pub (by
    change (!r.owed) = true
    rw [clear] <;> rfl)
  have last := good_publish g cut hit rfl
  refine ⟨?_, good_control (e := .beacon) last (.inr (.inl rfl)), absorb_publish_cut hit, ?_⟩
  · simp only [List.append_assoc] at done
    exact done
  · exact (coverage_after_publish accepted digest (r.lsn + 2)
      ⟨c.through, digest⟩ (r.lsn + 1)).mpr ⟨rfl, rfl, Nat.lt_succ_self _⟩

/-- Settlement of a successor opened at the predecessor end `n = w.rs.lsn` with `k = apps.length` decisions.
The boundary root through `n` is published at `n+k+5` and covered at `n+k+6`.
Own is the next record and targets the settled head `n+k+6`.
Its root is published at `n+k+10` and covered at `n+k+11`.
The schedule costs exactly `k+11` records. -/
structure Settlement (w : W) (time : Nat) (apps : List Decision) (prior next : Nat) : Prop where
  refused : W.onFlush fixed { w with rs := applied w.rs time apps } =
    { w with rs := applied w.rs time apps }
  boundary : acceptsCoverage ⟨w.rs.lsn, prior⟩ (w.rs.lsn + apps.length + 5)
    (w.rs.lsn + apps.length + 6) ⟨w.rs.lsn, prior⟩ (w.rs.lsn + apps.length + 5) = true
  ready : let r := released w.rs time apps
          r.lsn = w.rs.lsn + apps.length + 6 ∧ r.cut = none ∧ r.dirty = true ∧
            (w.phase = .serving → W.onFlush fixed { w with rs := r } =
              W.emit { w with rs := r } .cut)
  own : acceptsCoverage ⟨w.rs.lsn + apps.length + 6, next⟩ (w.rs.lsn + apps.length + 10)
    (w.rs.lsn + apps.length + 11) ⟨w.rs.lsn + apps.length + 6, next⟩
    (w.rs.lsn + apps.length + 10) = true
  replayed : ∃ final, replay verify w.rs (schedule w.rs time apps) = some final ∧
    Good final ∧ final.lsn = w.rs.lsn + apps.length + 11 ∧ final.cut = none ∧
    final.stored.map Root.through = some (w.rs.lsn + apps.length + 6)
  budget : (schedule w.rs time apps).length = apps.length + 11

theorem settle (w : W) (claimTime : Nat) (apps : List Decision) (prior next : Nat)
    (good : Good w.rs) : Settlement w claimTime apps prior next := by
  let c : Cut := ⟨w.rs.lsn, w.rs.stamp, true⟩
  have headA := applied_lsn w.rs claimTime apps
  obtain ⟨path, basis, free, cover⟩ :=
    land (c := c) (applied_replay w.rs claimTime apps) (applied_good claimTime apps good)
      (applied_owed w.rs claimTime apps) (applied_cut w.rs claimTime apps) prior
  rw [headA] at cover
  have tip : (released w.rs claimTime apps).lsn = w.rs.lsn + apps.length + 6 :=
    released_lsn w.rs claimTime apps
  have vacant : (released w.rs claimTime apps).cut = none := free
  have fresh : (released w.rs claimTime apps).dirty = true := applied_dirty w.rs claimTime apps
  have own := replay_snoc (e := .cut) path (verify_cut (applied_owed w.rs claimTime apps))
  let target : Cut := ⟨(released w.rs claimTime apps).lsn, (released w.rs claimTime apps).stamp, false⟩
  obtain ⟨done, final, clear, covered⟩ :=
    land (c := target) own (good_cut basis fresh) (applied_owed w.rs claimTime apps) rfl next
  change acceptsCoverage ⟨(released w.rs claimTime apps).lsn, next⟩
    ((released w.rs claimTime apps).lsn + 4) ((released w.rs claimTime apps).lsn + 5)
    ⟨(released w.rs claimTime apps).lsn, next⟩ ((released w.rs claimTime apps).lsn + 4) = true
    at covered
  rw [tip] at covered
  refine ⟨?_, cover, ⟨tip, vacant, fresh, ?_⟩, covered, ⟨_, done, final, ?_, clear, ?_⟩, ?_⟩
  · simp [W.onFlush, applied_cut]
  · intro serving
    unfold W.onFlush
    exact ite_eq_left (show canAppend fixed { w with rs := released w.rs claimTime apps } ∧
        (released w.rs claimTime apps).cut = none ∧ (released w.rs claimTime apps).dirty = true from
      ⟨⟨serving, Or.inl (applied_owed w.rs claimTime apps)⟩, vacant, fresh⟩)
  · show (released w.rs claimTime apps).lsn + 5 = w.rs.lsn + apps.length + 11
    omega
  · show some (released w.rs claimTime apps).lsn = some (w.rs.lsn + apps.length + 6)
    rw [tip]
  · simp only [schedule, landing, List.length_append, List.length_map, List.length_cons,
      List.length_nil] <;> omega

/-- Replay admission alone would accept an immediate Own after the decisions.
That Own would replace the pending boundary cut through the predecessor end with a cut through `n+k+2`,
so the boundary root would never be published. The writer refuses it (`Settlement.refused`). -/
theorem skipped (rs : RS) (time : Nat) (apps : List Decision) :
    verify (applied rs time apps) .cut = true ∧
    (absorb (applied rs time apps) .cut).cut =
      some (Cut.mk (rs.lsn + apps.length + 2) (applied rs time apps).stamp false) ∧
    (absorb (applied rs time apps) .cut).cut ≠ some ⟨rs.lsn, rs.stamp, true⟩ := by
  refine ⟨verify_cut (applied_owed rs time apps), ?_, fun same => ?_⟩
  · show some (Cut.mk (applied rs time apps).lsn (applied rs time apps).stamp false) =
      some (Cut.mk (rs.lsn + apps.length + 2) (applied rs time apps).stamp false)
    rw [applied_lsn]
  · have flag : (absorb (applied rs time apps) .cut).cut.map Cut.boundary = some false := rfl
    rw [same] at flag
    simp at flag

/-- At the held seat after the decisions, the flush handler resumes the pending boundary.
The reservation window names the next physical record and no Own is appended there. -/
theorem immediate {epoch ack : Nat} (r : RootPublication.Reservation epoch ack) (before : RS)
    (time : Nat) (apps : List Decision) (atHead : r.writer.rs = applied before time apps) :
    r.writer.rs.cut = some ⟨before.lsn, before.stamp, true⟩ ∧ r.writer.rs.dirty = true ∧
    r.writer.rs.lsn = before.lsn + apps.length + 2 ∧ r.window.position = ack + 1 ∧
    advance r.writer .cut = r.writer ∧ ¬ Appends r.writer .cut := by
  have pending : r.writer.rs.cut = some ⟨before.lsn, before.stamp, true⟩ := by
    rw [atHead]
    exact applied_cut before time apps
  have dirty : r.writer.rs.dirty = true := by
    rw [atHead]
    exact applied_dirty before time apps
  have lsn : r.writer.rs.lsn = before.lsn + apps.length + 2 := by
    rw [atHead]
    exact applied_lsn before time apps
  exact ⟨pending, dirty, lsn, r.next, FreshFlush.resume r _ pending⟩

/-- Ledger indices of the settled successor whose last decision is timed.
The Own root covers the settled head `n+k+6`, while the newest timed decision it freezes stays at `n+k+2`.
Under a stream basis these are the publication frontier and the grant, and they differ by four. -/
theorem frontier (rs : RS) (time : Nat) (pre : List Decision) (kind : Timed) (at_ : Nat)
    (basis : StreamBasis) (room : rs.lsn + pre.length + 7 + basis.offset ≤ 18446744073709551615) :
    (released rs time (pre ++ [.at kind at_])).lsn = rs.lsn + pre.length + 7 ∧
    (released rs time (pre ++ [.at kind at_])).stamp.row = rs.lsn + pre.length + 3 ∧
    (released rs time (pre ++ [.at kind at_])).stamp.time = at_ ∧
    basis.version (released rs time (pre ++ [.at kind at_])).lsn =
      some (rs.lsn + pre.length + 7 + basis.offset) ∧
    basis.version (released rs time (pre ++ [.at kind at_])).stamp.row =
      some (rs.lsn + pre.length + 3 + basis.offset) ∧
    basis.version (released rs time (pre ++ [.at kind at_])).lsn ≠
      basis.version (released rs time (pre ++ [.at kind at_])).stamp.row := by
  have len : (pre ++ [Decision.at kind at_]).length = pre.length + 1 := by simp
  have head : (released rs time (pre ++ [.at kind at_])).lsn = rs.lsn + pre.length + 7 := by
    have step := released_lsn rs time (pre ++ [.at kind at_])
    omega
  have split : (decided (claimed rs time) (pre ++ [.at kind at_])).stamp =
      (decided (decided (claimed rs time) pre) [.at kind at_]).stamp :=
    congrArg RS.stamp (decided_append (claimed rs time) pre [.at kind at_])
  have last : (decided (decided (claimed rs time) pre) [.at kind at_]).stamp =
      ⟨(decided (claimed rs time) pre).stamp.count + 1,
        (decided (claimed rs time) pre).lsn + 1, at_⟩ := rfl
  have frozen : (released rs time (pre ++ [.at kind at_])).stamp =
      ⟨(decided (claimed rs time) pre).stamp.count + 1,
        (decided (claimed rs time) pre).lsn + 1, at_⟩ := split.trans last
  have size := decided_lsn (claimed rs time) pre
  have two : (claimed rs time).lsn = rs.lsn + 2 := rfl
  have row : (released rs time (pre ++ [.at kind at_])).stamp.row = rs.lsn + pre.length + 3 := by
    rw [frozen]
    show (decided (claimed rs time) pre).lsn + 1 = _
    omega
  have low : rs.lsn + pre.length + 3 + basis.offset ≤ 18446744073709551615 := by omega
  have hi : basis.version (released rs time (pre ++ [.at kind at_])).lsn =
      some (rs.lsn + pre.length + 7 + basis.offset) := by
    rw [head]
    unfold StreamBasis.version
    rw [ite_eq_left room]
  have lo : basis.version (released rs time (pre ++ [.at kind at_])).stamp.row =
      some (rs.lsn + pre.length + 3 + basis.offset) := by
    rw [row]
    unfold StreamBasis.version
    rw [ite_eq_left low]
  refine ⟨head, row, by rw [frozen], hi, lo, fun same => ?_⟩
  have eq := Option.some.inj (hi.symm.trans (same.trans lo))
  omega

/-- The native successor flush at the predecessor end `n` selected by cut sampling. -/
structure Flush (w : W) (time : Nat) (apps : List Decision) (n prior next : Nat) : Prop where
  head : w.rs.lsn = n
  opened : (absorb w.rs .boundary).lsn = n + 1
  pending : (applied w.rs time apps).lsn = n + apps.length + 2 ∧
    (applied w.rs time apps).cut = some ⟨n, w.rs.stamp, true⟩
  settlement : Settlement w time apps prior next

variable {V : Type} {s : NativeSegment.Keeper V} {S T epoch time n : Nat}
  {g : _root_.Logkeeper.Ideal.Genesis Nat Nat} {votes : Nat → Bool}
  {e : NativeControl.Encoding V} {rows : List (NativeControl.Slot V)}

/-- Replay the native cut selection on the opened predecessor itself.
The writer fold must sit at the sampled physical end, the same end `select` returns.
Then the boundary is the keeper's `n+1`, the immediate Own is refused and settlement follows. -/
theorem native (h : NativeSegment.Opened e rows s S T epoch time n g votes)
    (w : W) (claimTime : Nat) (apps : List Decision) (prior next : Nat)
    (good : Good w.rs) (atEnd : w.rs.lsn = rows.length) :
    Flush w claimTime apps n prior next ∧
    (NativeSegment.after e rows s T n votes).wlen T = n + 1 ∧
    (∀ live, NativeSegment.select e rows s S T live =
      some (⟨n, FrozenPredecessor.completed live⟩, NativeSegment.row e rows n)) := by
  have head : w.rs.lsn = n := atEnd.trans h.length
  have lsn : (applied w.rs claimTime apps).lsn = n + apps.length + 2 := by
    rw [applied_lsn, head]
  have cut : (applied w.rs claimTime apps).cut = some ⟨n, w.rs.stamp, true⟩ := by
    rw [applied_cut, head]
  exact ⟨⟨head, congrArg (· + 1) head, ⟨lsn, cut⟩, settle w claimTime apps prior next good⟩,
    h.ready.tip, h.selection⟩

end RTDB.System.Multi.SuccessorFlush
