import RTDB.Recovery.Tail
import RTDB.System.Multi.RecoveredImage

set_option autoImplicit false

/-!
# A tail reply over the keeper journal is a recovered-image page

The recovery tail (`Recovery.Tail.Reply`) reads pages of one logical log: each reply's view is
a prefix of that log. When the log is the keeper journal of a reachable state, every record a
reply returns is the keeper's installed history at its position (`tail_record`), so under any
checkpoint verified at that state that reaches the reply's end the reply is a verified page with
the same extent and records (`replyPage`). A decoded and legal reply is then a step of the
recovered image's run (`Page.ofReply`), at exactly the reply's interval.

This is the keeper half of placing a recovered image: the tail the production reader consumes
refines `RecoveredImage.Page`. Which checkpoint the opening installs, and that the store
register published and serves it (`Published`, `Opened`), stay premises of the store.
-/

namespace RTDB.System.Multi.RecoveredImage

open _root_.Logkeeper.Ideal
open RTDB.Core.Resolve
open RTDB.Log.Logkeeper (journal journal_slot)

variable {W B D X V A : Type} {H : ChainHash D B} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X}

/-- Every record of a tail reply over the keeper journal of `s` is the keeper's installed
history at its position. -/
theorem tail_record {s : Sys Nat W B X} (p : Recovery.Tail.Reply (journal s).history) (k : Nat)
    (inside : k < p.page.records.length) :
    history s (p.page.after + k + 1) = p.page.records[k] := by
  have size := inside
  rw [Log.page_length] at size
  have available := p.page.available
  have lo : p.page.after < p.page.after + k + 1 := by omega
  have hi : p.page.after + k + 1 ≤ p.page.through := by omega
  have slot := p.page.at_position lo hi
  have index : p.page.after + k + 1 - p.page.after - 1 = k := by omega
  rw [index] at slot
  obtain ⟨suffix, same⟩ := p.prefixOf
  have longer : p.view.history.length ≤ (journal s).history.length := by
    have hlen := congrArg List.length same
    rw [List.length_append] at hlen
    omega
  have inView : p.page.after + k + 1 - 1 < p.view.history.length := by
    unfold Log.View.head at available
    omega
  have lift : p.view.history[p.page.after + k + 1 - 1]? =
      (journal s).history[p.page.after + k + 1 - 1]? := by
    have hget := congrArg (fun l => l[p.page.after + k + 1 - 1]?) same
    rw [List.getElem?_append_left inView] at hget
    exact hget
  have within : p.page.after + k + 1 ≤ (journal s).head := by
    unfold Log.View.head
    unfold Log.View.head at available
    omega
  have stored := journal_slot (a := s) (Nat.succ_pos _) within
  have found : p.page.records[k]? = some (history s (p.page.after + k + 1)) :=
    slot.trans (lift.trans stored)
  exact Option.some.inj (found.symm.trans (List.getElem?_eq_getElem inside))

/-- A tail reply over the keeper journal of `s`, as the verified page of a checkpoint verified at
`s` that reaches the reply's end: same start, same records. `kept` says that the run hashed the chain
of this history through the checkpoint. -/
def replyPage (inj : ChainInjective H) {s : Sys Nat W B X} (reach : Reachable H d0 s)
    {cp : Checkpoint D B} (verified : cp.Verified H d0 s)
    (p : Recovery.Tail.Reply (journal s).history) (within : p.page.through ≤ cp.through)
    (kept : Hashed H d0 (history s) cp.through) :
    Log.Logkeeper.VerifiedPage H d0 s :=
  .ofHistory inj reach verified (after := p.page.after) (records := p.page.records)
    (by
      rw [Log.page_length]
      have ordered := p.page.ordered
      omega)
    (fun k inside => tail_record p k inside) kept

/-- A decoded, legal tail reply over the keeper journal at `states j` is a page of the recovered
image's run at exactly the reply's interval. -/
theorem Page.ofReply {line : Log.Logkeeper.Timeline H d0 key states} {src : Source B V A}
    {xs : List (Chunk V A)} {i j : Nat} (inj : ChainInjective H) {cp : Checkpoint D B}
    (verified : cp.Verified H d0 (states j)) (p : Recovery.Tail.Reply (journal (states j)).history)
    (within : p.page.through ≤ cp.through)
    (kept : Hashed H d0 (history (states j)) cp.through) (later : i ≤ j)
    {frames : List (Core.Framed V)} {items : Chunk V A}
    (read : pageFrames src.basis src.openFrame p.page.after p.page.records = some frames)
    (decoded : frames.mapM (src.codec.read src.basis) = some items)
    (legal : Multi.Record.Valid src.producer (Retained.project (events xs)) items) :
    Page line src xs i p.page.after j p.page.through items := by
  have ends : p.page.after + p.page.records.length = p.page.through := by
    rw [Log.page_length]
    have ordered := p.page.ordered
    omega
  have built : Page line src xs i p.page.after j (p.page.after + p.page.records.length) items :=
    Page.checked (replyPage inj (line.prefixAt j).rooted.syncTrace.reachable verified p within kept)
      later read decoded legal
  rw [ends] at built
  exact built

/-- A run of the recovered image extends by any decoded, legal tail reply over the keeper journal
that starts where the run ends. -/
theorem Run.ofReply {line : Log.Logkeeper.Timeline H d0 key states} {src : Source B V A}
    {xs : List (Chunk V A)} {i n j : Nat} (inj : ChainInjective H) {cp : Checkpoint D B}
    (prior : Run line src i n xs) (verified : cp.Verified H d0 (states j))
    (p : Recovery.Tail.Reply (RTDB.Log.Logkeeper.journal (states j)).history) (start : p.page.after = n)
    (within : p.page.through ≤ cp.through)
    (kept : Hashed H d0 (history (states j)) cp.through) (later : i ≤ j)
    {frames : List (Core.Framed V)} {items : Chunk V A}
    (read : pageFrames src.basis src.openFrame p.page.after p.page.records = some frames)
    (decoded : frames.mapM (src.codec.read src.basis) = some items)
    (legal : Multi.Record.Valid src.producer (Retained.project (events xs)) items) :
    Run line src j p.page.through (xs ++ [items]) := by
  have page := Page.ofReply (line := line) inj verified p within kept later read decoded legal
  rw [start] at page
  exact .next prior page

end RTDB.System.Multi.RecoveredImage
