import RTDB.System.Multi.FreshFlush
import RTDB.System.Multi.NativeSegment

set_option autoImplicit false

/-!
Successor flush and settlement at an arbitrary predecessor end.

A successor opens on a segment continuing a sealed predecessor whose physical end is `n`.
Its boundary occupies `n+1` and leaves a pending boundary cut through `n`.
A claim and an application may follow at `n+2` and `n+3`, but the writer cannot emit Own while the boundary is pending (`W.onFlush`, `begin_cut` resuming through `flush_start`).
Settlement lands the boundary root with two tables, a publication and its coverage, so the settled head is `n+7`.
Only then does Own freeze the last transaction at `n+8`, and its own two tables, publication and coverage end at `n+12`.
Every position here is computed from the replayed fold, never fixed in advance.
The head-30 schedule of the numbered notes history and the customer successor at 3 are instances.
This is replay metadata, conditional on authenticated root identities and file contents.
-/

namespace RTDB.System.Multi.SuccessorFlush

open Schedule
open _root_.RTDB.Writer.RootLife (acceptsCoverage)

/-- Boundary, claim and one application on top of the predecessor fold. -/
def applied (rs : RS) (time : Nat) (app : Decision) :=
  absorb (absorb (absorb rs .boundary) (.tx (.at .claim time))) (.tx app)

private def tables (rs : RS) := absorb (absorb rs (.file .material)) (.file .receipts)

private def landing (rs : RS) (c : Cut) : List Entry :=
  [.file .material, .file .receipts, .publish ((tables rs).fresh c), .beacon]

private def landed (rs : RS) (c : Cut) :=
  absorb (absorb (tables rs) (.publish ((tables rs).fresh c))) .beacon

/-- Publish the predecessor boundary even though two more records have arrived.
Only the next snapshot can contain the application. -/
def released (rs : RS) (time : Nat) (app : Decision) :=
  landed (applied rs time app) ⟨rs.lsn, rs.stamp, true⟩

/-- The settled successor schedule: opening, settlement of the boundary, Own and its landing. -/
def schedule (rs : RS) (claimTime : Nat) (application : Decision) : List Entry :=
  let r := released rs claimTime application
  [.boundary, .tx (.at .claim claimTime), .tx application] ++
    landing (applied rs claimTime application) ⟨rs.lsn, rs.stamp, true⟩ ++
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

/-- Settlement of a successor opened at the predecessor end `w.rs.lsn`.
The boundary root through the end is published six records later and covered at seven.
Own is the eighth record and targets the settled head.
Its root is published at eleven and covered at twelve.
The schedule costs exactly twelve records. -/
structure Settlement (w : W) (time : Nat) (app : Decision) (prior next : Nat) : Prop where
  refused : W.onFlush fixed { w with rs := applied w.rs time app } =
    { w with rs := applied w.rs time app }
  boundary : acceptsCoverage ⟨w.rs.lsn, prior⟩ (w.rs.lsn + 6) (w.rs.lsn + 7)
    ⟨w.rs.lsn, prior⟩ (w.rs.lsn + 6) = true
  ready : let r := released w.rs time app
          r.lsn = w.rs.lsn + 7 ∧ r.cut = none ∧ r.dirty = true ∧
            (w.phase = .serving → W.onFlush fixed { w with rs := r } =
              W.emit { w with rs := r } .cut)
  own : acceptsCoverage ⟨w.rs.lsn + 7, next⟩ (w.rs.lsn + 11) (w.rs.lsn + 12)
    ⟨w.rs.lsn + 7, next⟩ (w.rs.lsn + 11) = true
  replayed : ∃ final, replay verify w.rs (schedule w.rs time app) = some final ∧
    Good final ∧ final.lsn = w.rs.lsn + 12 ∧ final.cut = none ∧
    final.stored.map Root.through = some (w.rs.lsn + 7)
  budget : (schedule w.rs time app).length = 12

theorem settle (w : W) (claimTime : Nat) (application : Decision) (prior next : Nat)
    (good : Good w.rs) : Settlement w claimTime application prior next := by
  let c : Cut := ⟨w.rs.lsn, w.rs.stamp, true⟩
  let r := released w.rs claimTime application
  have trace : replay verify w.rs [.boundary, .tx (.at .claim claimTime), .tx application] =
      some (applied w.rs claimTime application) := rfl
  have g := good_tx (good_tx (good_boundary good) (.at .claim claimTime)) application
  obtain ⟨path, basis, free, cover⟩ := land (c := c) trace g rfl rfl prior
  have tip : r.lsn = w.rs.lsn + 7 := rfl
  have vacant : r.cut = none := free
  have fresh : r.dirty = true := rfl
  have own := replay_snoc (e := .cut) path rfl
  let target : Cut := ⟨r.lsn, r.stamp, false⟩
  obtain ⟨done, final, clear, covered⟩ :=
    land (c := target) own (good_cut basis fresh) rfl rfl next
  change acceptsCoverage ⟨w.rs.lsn, prior⟩ (w.rs.lsn+6) (w.rs.lsn+7)
    ⟨w.rs.lsn, prior⟩ (w.rs.lsn+6) = true at cover
  change acceptsCoverage ⟨w.rs.lsn+7, next⟩ (w.rs.lsn+11) (w.rs.lsn+12)
    ⟨w.rs.lsn+7, next⟩ (w.rs.lsn+11) = true at covered
  refine ⟨?_, cover, ⟨tip, free, fresh, ?_⟩, covered,
    ⟨_, done, final, congrArg (· + 5) tip, clear, congrArg some tip⟩, rfl⟩
  · simp [W.onFlush, applied, absorb]
  · intro serving
    unfold W.onFlush
    exact ite_eq_left (show canAppend fixed { w with rs := r } ∧ r.cut = none ∧ r.dirty = true from
      ⟨⟨serving, Or.inl rfl⟩, vacant, fresh⟩)

/-- Replay admission alone would accept an immediate Own after the application.
That Own would overwrite the pending boundary cut through the predecessor end with a cut through `n+3`,
so the boundary root would never be published. The writer refuses it (`Settlement.refused`). -/
theorem skipped (rs : RS) (time : Nat) (app : Decision) :
    verify (applied rs time app) .cut = true ∧
    (absorb (applied rs time app) .cut).cut =
      some ⟨rs.lsn + 3, (applied rs time app).stamp, false⟩ ∧
    (absorb (applied rs time app) .cut).cut ≠ some ⟨rs.lsn, rs.stamp, true⟩ := by
  refine ⟨verify_cut rfl, rfl, fun same => ?_⟩
  simp [absorb, applied] at same

/-- At the held seat after the application, the flush handler resumes the pending boundary.
The reservation window names the next physical record, `n+4`, and no Own is appended there. -/
theorem immediate {epoch ack : Nat} (r : RootPublication.Reservation epoch ack) (before : RS)
    (time : Nat) (decision : Decision) (atHead : r.writer.rs = applied before time decision) :
    r.writer.rs.cut = some ⟨before.lsn, before.stamp, true⟩ ∧ r.writer.rs.dirty = true ∧
    r.writer.rs.lsn = before.lsn + 3 ∧ r.window.position = ack + 1 ∧
    advance r.writer .cut = r.writer ∧ ¬ Appends r.writer .cut := by
  have pending : r.writer.rs.cut = some ⟨before.lsn, before.stamp, true⟩ := by
    rw [atHead] <;> rfl
  refine ⟨pending, by rw [atHead] <;> rfl, by rw [atHead] <;> rfl, r.next,
    FreshFlush.resume r _ pending⟩

/-- Ledger indices of the settled successor. The Own root covers the settled head `n+7`,
while the newest timed decision it freezes remains the application at `n+3`.
Under a stream basis these are the publication frontier and the grant, and they differ by four. -/
theorem frontier (rs : RS) (time : Nat) (kind : Timed) (at_ : Nat) (basis : StreamBasis)
    (room : rs.lsn + 7 + basis.offset ≤ 18446744073709551615) :
    let r := released rs time (.at kind at_)
    r.lsn = rs.lsn + 7 ∧ r.stamp.row = rs.lsn + 3 ∧ r.stamp.time = at_ ∧
      r.stamp.count = rs.stamp.count + 2 ∧
      basis.version r.lsn = some (rs.lsn + 7 + basis.offset) ∧
      basis.version r.stamp.row = some (rs.lsn + 3 + basis.offset) ∧
      basis.version r.lsn ≠ basis.version r.stamp.row := by
  intro r
  have low : rs.lsn + 3 + basis.offset ≤ 18446744073709551615 := by omega
  have head : r.lsn = rs.lsn + 7 := rfl
  have row : r.stamp.row = rs.lsn + 3 := rfl
  have hi : basis.version r.lsn = some (rs.lsn + 7 + basis.offset) := by
    rw [head]
    unfold StreamBasis.version
    rw [if_pos room]
  have lo : basis.version r.stamp.row = some (rs.lsn + 3 + basis.offset) := by
    rw [row]
    unfold StreamBasis.version
    rw [if_pos low]
  refine ⟨head, row, rfl, rfl, hi, lo, fun same => ?_⟩
  have eq := Option.some.inj (hi.symm.trans (same.trans lo))
  omega

/-- The native successor flush at the predecessor end `n` selected by cut sampling. -/
structure Flush (w : W) (time : Nat) (app : Decision) (n prior next : Nat) : Prop where
  head : w.rs.lsn = n
  opened : (absorb w.rs .boundary).lsn = n + 1
  pending : (applied w.rs time app).lsn = n + 3 ∧
    (applied w.rs time app).cut = some ⟨n, w.rs.stamp, true⟩
  settlement : Settlement w time app prior next

variable {V : Type} {s : NativeSegment.Keeper V} {S T epoch time n : Nat}
  {g : _root_.Logkeeper.Ideal.Genesis Nat Nat} {votes : Nat → Bool}
  {e : NativeControl.Encoding V} {rows : List (NativeControl.Slot V)}

/-- Replay the native cut selection on the opened predecessor itself.
The writer fold must sit at the sampled physical end, the same end `select` returns.
Then the boundary is the keeper's `n+1`, the immediate Own is refused and settlement follows. -/
theorem native (h : NativeSegment.Opened e rows s S T epoch time n g votes)
    (w : W) (claimTime : Nat) (application : Decision) (prior next : Nat)
    (good : Good w.rs) (atEnd : w.rs.lsn = rows.length) :
    Flush w claimTime application n prior next ∧
    (NativeSegment.after e rows s T n votes).wlen T = n + 1 ∧
    (∀ live, NativeSegment.select e rows s S T live =
      some (⟨n, FrozenPredecessor.completed live⟩, NativeSegment.row e rows n)) := by
  obtain ⟨opened, lsn, cut, _⟩ := h.pending w claimTime application atEnd
  have head : w.rs.lsn = n := atEnd.trans h.length
  have cursor : (NativeSegment.after e rows s T n votes).wlen T = n + 1 :=
    opened.symm.trans (congrArg (· + 1) head)
  exact ⟨⟨head, congrArg (· + 1) head, ⟨lsn, cut⟩, settle w claimTime application prior next good⟩,
    cursor, h.selection⟩

end RTDB.System.Multi.SuccessorFlush
