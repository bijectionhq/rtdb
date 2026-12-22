import Logkeeper.DropCalls
import Logkeeper.FreshCalls
import Logkeeper.SealCalls
import RTDB.System.LogCalls

set_option autoImplicit false

/-!
# The events of each Logkeeper operation

`LogCalls.Performed` had one premise from Logkeeper, `events`: each operation makes only events that `Act` describes.
This file replaces it. `kinds` lists the kinds of event that each operation makes. `Event` says what one event of each
kind is: what the code had checked when the write left, and what the write changed. `Event.act` derives `Act` from it,
so `Called.performed` is an execution of `LogCalls` without the premise `events`.

## The map

The first column is Logkeeper's CONTRACT 9.5, read at the pinned revision.

| Operation | Shipped code | Its events (`kinds`) | What links an event to `Act` |
| --- | --- | --- | --- |
| `birth` | `Heads::birth` | none. An execution starts at the birth of its database, and a second birth finds the slot taken (`Condition::Absent`) | `birth_is_silent` |
| `retireUnborn` | `Heads::retire_unborn` | none. It takes only a slot that no head ever had, so there is no execution | `retire_is_silent` |
| `annex` | `Heads::set_annex` | `annex` | `Event.act`. At most one: `lands_once` |
| `fence` | `Maintenance::fence`, `FenceRound::recover` | `ask`, `look`, `fence`, `repair` | `FenceCalls` |
| `release` | `Maintenance::release` | `fence`, `bytes` | `FenceCalls.Shut`, `DropCalls.Released` |
| `read` | `Log::fresh`, `SegmentReads::read`, a settlement | `ask`, `look`, `answer`, `count` | `FenceCalls`, `FreshCalls.Answer`, `AppendCalls.Raised` |
| `append` | `Writer::append` | `ask`, `look`, `batch`, `packet`, `note`, `count` | `AppendCalls.Sent` and `Raised`, `LogCalls.PacketTaken`, `Event.act` for a note |
| `deleteKey` | `SegmentKeys::delete` with a `DeadKey` of `admit_covered_keys` or `admit_ended_keys` | `covered`, `ended` | `covered_act` over `DropCalls.Delete` and `Admitted`, `Event.act` for `ended` |
| `dropSegment` | `Maintenance::drop_segment` | `ask`, `look`, `fence`, `covered`, `bytes` | as `fence`, `deleteKey` and `release` |
| `probe` | `Log::probe_keys` | `key`, `sweep` | `Event.act` |
| `maintain` | the worker of each node (`log/maintenance/idle.rs`), which `Log::wake_retirements` only hurries | `sweep`, `fence`, `bytes` | `Event.act`, and as `release` |
| `seal` | `Log::seal`, `Writer::reseal` | those of `fence`; `declare`, `create`, `key`; then one of `close`, `wake`, `endParked`, `movePool`, `lose`; `sweep` | `SealCalls.Put` for `close`, `SealCalls.woke` for `wake`, `Event.act` for the rest |

## What this proves, and what it does not

* For `close`, `wake`, `batch`, `count`, `repair`, `answer` and `covered` the clause of `Act` is derived from what the
  code compared.
* For `annex`, `note`, `declare`, `create`, `key`, `endParked`, `movePool`, `ended`, `sweep` and `lose` the fields of the
  constructor are the clauses of `Act` themselves, at the instants when the code read them. There `Event.act` proves
  only that they are enough. That the code checks them is read from the code, except for the parts that follow.
* Two contracts of Logkeeper's Verus area `log_rules` give parts of the head writes. They were not run at the pinned
  revision, and no theorem here takes them.
  - `annex`: `HeadRecord::stage` (`contract/src/head_record.rs`). It accepts only the expected version. Then it writes
    the next version and the requested annex, and keeps the database, the feed key, the nonce and the head. The end, the
    root and the pool of a move are in what it keeps.
  - `endParked` and `movePool`: `Replacement::over` (`src/log/heads/replacement.rs`). The new record has the next
    version and the end and chain of the parked head (`resumes`). It says nothing about the new root, pool or annex.
* Of these writes the following stays read from `src/log/heads/put.rs`. `Annexed::over` gives its own record, version and
  annex to `prepare_annex`, and keeps the tag that it was given. `Write::of` takes the key and the bytes from that record.
  `HeadAuthority::write` hands the key, the bytes and the condition on unchanged. `Heads::set_annex` passes the pair of
  one read.
* `Sys` has no annex. So no theorem here says which annex a head has after a seal.
* That a call makes only events of its `kinds` is read from the code too. It is the premise `Called.hands`.

## The premises

| Premise | Owner | What supplies it |
| --- | --- | --- |
| `Called.hands` | RTDB for the call, Logkeeper for the kind and its record | The table above, and `LogCalls` for the list of calls. |
| `head` of a head write | The register | HEAD-CAS: a put lands only over the version that it names. |
| `live` of an annex | Logkeeper | `HeadRecord::prepare_annex` refuses an ended head. |
| `made` of a `covered` or a `sweep` | Logkeeper | The key was made before the delete left. For `covered`, `DropCalls.Admitted.made` derives it from `Backed` and the run so far, and `covered_made` states that here. The sweep takes a key that it had listed. |
| `ended`, the mark on the state | The model | The code makes one delete. The model marks it as an erasure if a seal had recorded an end of the segment. |

Lean was not run on this file.
-/

namespace RTDB.System.OperationEvents

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Ledger Built)
open _root_.Logkeeper.NativeMoves (Act Moved Landed Homes Backed LossBasis)
open _root_.Logkeeper.ReplacedWriter (CallsAt Claim Vote inRun)
open _root_.Logkeeper.FenceCalls (Question Look Shut Repaired)
open _root_.Logkeeper.FreshCalls (Answer)
open _root_.Logkeeper.AppendCalls (Sent Raised)
open _root_.Logkeeper.DropCalls (Admitted Delete Released)
open _root_.Logkeeper.SealCalls (Departed Put KeyStored)
open _root_.Logkeeper.VerusSpecs.Replacement (Standing resumes)
open WriterReplacement (Execution)
open LogCalls (Operation Made Performed PacketTaken act_of_move)

variable {W R D X : Type} {H : ChainHash D R} {d0 : D}

/-! ## The map -/

inductive Kind where
  /-- A round starts. -/
  | ask
  /-- A keeper reads its slot for a round. -/
  | look
  /-- A fresh read answers. -/
  | answer
  /-- A keeper fences its slot. -/
  | fence
  /-- A keeper takes a repair. -/
  | repair
  /-- The writer adds a packet to its log. -/
  | batch
  /-- A keeper takes a packet. -/
  | packet
  /-- A keeper takes a commit without a record. -/
  | note
  /-- The writer raises its commit. -/
  | count
  /-- A new segment gets its genesis. -/
  | declare
  /-- A member creates its slot of it. -/
  | create
  /-- Its key is stored. -/
  | key
  /-- A head write closes the hot segment. -/
  | close
  /-- A head write resumes a parked head. -/
  | wake
  /-- A head write ends a parked head. -/
  | endParked
  /-- A head write moves a parked head to another pool. -/
  | movePool
  /-- A head write declares the hot segment lost. -/
  | lose
  /-- A head write replaces the annex. -/
  | annex
  /-- A delete takes the key of a segment that a checkpoint covers. -/
  | covered
  /-- A delete takes a key after the final end. -/
  | ended
  /-- A delete takes a key that no head can name. -/
  | sweep
  /-- A keeper drops the bytes of a segment whose key is gone. -/
  | bytes
  deriving DecidableEq

/-- The kinds of event that an operation makes, prompt or late. -/
def kinds : Operation → List Kind
  | .birth => []
  | .retireUnborn => []
  | .annex => [.annex]
  | .fence => [.ask, .look, .fence, .repair]
  | .release => [.fence, .bytes]
  | .read => [.ask, .look, .answer, .count]
  | .append => [.ask, .look, .batch, .packet, .note, .count]
  | .deleteKey => [.covered, .ended]
  | .dropSegment => [.ask, .look, .fence, .covered, .bytes]
  | .probe => [.key, .sweep]
  | .maintain => [.sweep, .fence, .bytes]
  | .seal => [.ask, .look, .fence, .repair, .declare, .create, .key, .close, .wake, .endParked, .movePool, .lose, .sweep]

/-! ## One event -/

/-- What the seal of a parked head had checked when its record left at `left`. `SealCalls.woke` takes these. -/
structure Resumes (H : ChainHash D R) (d0 : D) (t : Execution W R X) (c : CallsAt Nat Nat W R D X)
    (read left T through version : Nat) (root : Nat → R) (g : Genesis Nat W) (old new : Standing D) : Prop where
  saw : c.head read left (.cold through root) version
  reads : _root_.Logkeeper.SealCalls.Reads (.cold through root) version old
  ends : old.through.1 = through
  follows : resumes old new
  key : KeyStored c left old new
  body : c.named left T g
  segment : new.segment = some T
  base : g.base = new.through.1 + 1
  source : _root_.Logkeeper.ReplacedWriter.Continues H d0 c ((t.state left).log T) root through

/-- Event `n` is one event of a kind, with what the code had checked when the write left. -/
inductive Event (policy : _root_.Logkeeper.QuorumMeet.Policy) (H : ChainHash D R) (d0 : D) (t : Execution W R X)
    (c : CallsAt Nat Nat W R D X) (n : Nat) : Kind → Prop
  | ask {q : Nat} (question : Question t n q) : Event policy H d0 t c n .ask
  | look {q k S : Nat} (look : Look t c n q k S) : Event policy H d0 t c n .look
  | answer {q x : Nat} (answer : Answer policy t c n q x) : Event policy H d0 t c n .answer
  | fence {k S : Nat} (shut : Shut t c n k S) : Event policy H d0 t c n .fence
  | repair {k S p : Nat} (repaired : Repaired t c n k S p) : Event policy H d0 t c n .repair
  | batch {a S p : Nat} {g : Genesis Nat W} {claim : Claim R} {writes : Nat → Nat → Prop}
      (sent : Sent t c a S g claim writes) (wrote : writes p n) : Event policy H d0 t c n .batch
  | packet (event : t.event n = .move) (still : (t.state (n + 1)).sealed = (t.state n).sealed)
      (taken : PacketTaken c n (t.state n) (t.state (n + 1))) : Event policy H d0 t c n .packet
  | note {k S : Nat} (event : t.event n = .move) (slot : (t.state n).created k S = true) (store : c.runs n k S)
      (after : t.state (n + 1) = { t.state n with
        cseen := fun k' T => if k' = k ∧ T = S then max ((t.state n).cseen k S) ((t.state n).wcommit S)
          else (t.state n).cseen k' T,
        now := (t.state n).now + 1 }) : Event policy H d0 t c n .note
  | count {S last : Nat} {g : Genesis Nat W} {votes : List (Vote Nat)} (raised : Raised policy t c n S last g votes) :
      Event policy H d0 t c n .count
  | declare {S : Nat} {g : Genesis Nat W} {pre : Nat → R} (event : t.event n = .move) (fresh : c.drewSegment n S)
      (base : 1 ≤ g.base)
      (after : t.state (n + 1) = { t.state n with
        gen := upd (t.state n).gen S (some g), log := upd (t.state n).log S pre,
        wlen := upd (t.state n).wlen S (g.base - 1), wcommit := upd (t.state n).wcommit S 0,
        acc := fun k T => if T = S then g.base - 1 else (t.state n).acc k T,
        aacc := fun k T => if T = S then g.base - 1 else (t.state n).aacc k T,
        created := fun k T => if T = S then false else (t.state n).created k T,
        trimBase := fun k T => if T = S then g.base else (t.state n).trimBase k T,
        fenced := fun k T => if T = S then false else (t.state n).fenced k T,
        cseen := fun k T => if T = S then 0 else (t.state n).cseen k T,
        now := (t.state n).now + 1 }) : Event policy H d0 t c n .declare
  | create {k S : Nat} {g : Genesis Nat W} (event : t.event n = .move) (body : c.named n S g)
      (member : k ∈ g.members) (store : c.runs n k S) (absent : (t.state n).created k S = false)
      (after : t.state (n + 1) = { t.state n with
        created := fun k' T => if k' = k ∧ T = S then true else (t.state n).created k' T,
        now := (t.state n).now + 1 }) : Event policy H d0 t c n .create
  | key {S expected : Nat} {x : X} (event : t.event n = .move) (slot : c.putKey n S) (fresh : c.drewKey n x)
      (after : t.state (n + 1) = { t.state n with
        keys := upd (t.state n).keys S (.live x),
        kmade := upd (t.state n).kmade S (some (x, (t.state n).now)),
        keyExpected := upd (t.state n).keyExpected S (some expected),
        drawn := x :: (t.state n).drawn, now := (t.state n).now + 1 }) : Event policy H d0 t c n .key
  | close {left q S E destination version : Nat} {F : Nat → Bool} {nx : Next R} {lands : Nat → Prop}
      (departed : Departed policy H d0 t c left q S F E nx version)
      (put : Put t c left q S F E nx destination version lands) (landed : lands n) : Event policy H d0 t c n .close
  | wake {read left T through version : Nat} {root : Nat → R} {g : Genesis Nat W} {old new : Standing D}
      (event : t.event n = .move) (order : left ≤ n) (head : c.head n n (.cold through root) version)
      (record : Resumes H d0 t c read left T through version root g old new)
      (after : t.state (n + 1) = { t.state n with
        head := .hot T, ver := (t.state n).ver + 1,
        installed := upd (t.state n).installed T (some (t.state n).now),
        hotAt := upd (t.state n).hotAt (t.state n).ver (some T), now := (t.state n).now + 1 }) :
      Event policy H d0 t c n .wake
  | endParked {through version : Nat} {root : Nat → R} (event : t.event n = .move)
      (head : c.head n n (.cold through root) version)
      (after : t.state (n + 1) = (t.state n).endCold through root (.done through)) : Event policy H d0 t c n .endParked
  | movePool {through version destination : Nat} {root : Nat → R} (event : t.event n = .move)
      (head : c.head n n (.cold through root) version)
      (after : t.state (n + 1) = { t.state n with
        pool := destination, ver := (t.state n).ver + 1, now := (t.state n).now + 1 }) :
      Event policy H d0 t c n .movePool
  | lose {S version before left : Nat} {g : Genesis Nat W} {named : List Nat} {p : Checkpoint D R}
      (event : t.event n = .move) (order : left ≤ n) (head : c.head n n (.hot S) version) (body : c.named left S g)
      (width : g.members.length = policy.width)
      (enough : _root_.Logkeeper.ReplacedWriter.HeldBy policy g.members named)
      (gone : ∀ k ∈ named, (t.state n).gone k S = true)
      (others : ∀ k ∈ g.members, k ∉ named → ∃ v, v.keeper = k ∧ c.fencedAt before left S v)
      (basis : LossBasis policy H d0 t c left S g p) (covers : g.base ≤ p.through + 1)
      (after : t.state (n + 1) = { t.state n with
        head := .done, ver := (t.state n).ver + 1,
        lost := upd (t.state n).lost S
          (some ⟨p.through, p.root, (t.state n).now, fun k => (t.state n).aacc k S⟩),
        hist := (t.state n).log S, frontier := p.through, now := (t.state n).now + 1 }) :
      Event policy H d0 t c n .lose
  | annex {h : Head R} {version : Nat} (event : t.event n = .move) (head : c.head n n h version) (live : h ≠ .done)
      (after : t.state (n + 1) = { t.state n with ver := (t.state n).ver + 1, now := (t.state n).now + 1 }) :
      Event policy H d0 t c n .annex
  | covered {named read left S : Nat} {p : Checkpoint D R} {lands : Nat → Prop}
      (admitted : Admitted policy t c named read left S p) (made : (t.state left).keys S ≠ .absent)
      (delete : Delete t left S lands) (landed : lands n) : Event policy H d0 t c n .covered
  | ended {read left version S : Nat} (event : t.event n = .move) (order : left ≤ n)
      (saw : c.head read left .done version)
      (erases : (∃ sr, (t.state n).sealed S = some sr) → t.state (n + 1) = { t.state n with
        keys := upd (t.state n).keys S .deleted, erased := upd (t.state n).erased S true,
        now := (t.state n).now + 1 })
      (discards : (t.state n).sealed S = none → t.state (n + 1) = (t.state n).discardOrphan S) :
      Event policy H d0 t c n .ended
  | sweep {left wonAt expected T : Nat} (event : t.event n = .move) (order : left ≤ n)
      (walk : ListedWalk (t.state left) wonAt) (lost : walk.Deletable T expected)
      (made : (t.state left).keys T ≠ .absent)
      (after : t.state (n + 1) = (t.state n).discardOrphan T) : Event policy H d0 t c n .sweep
  | bytes {S k : Nat} {g : Genesis Nat W} {drops : Nat → Nat → Prop} (released : Released t c S g drops)
      (gave : drops k n) : Event policy H d0 t c n .bytes

section
variable {policy : _root_.Logkeeper.QuorumMeet.Policy} {t : Execution W R X} {c : CallsAt Nat Nat W R D X} {n : Nat}

/-! ## Each event is one that the execution allows -/

theorem act_of_landed (event : t.event n = .move) (still : (t.state (n + 1)).sealed = (t.state n).sealed)
    (landed : Landed policy H d0 t c n (t.state (n + 1))) : Act policy H d0 t c n := by
  unfold Act
  rw [event]
  exact ⟨.inr landed, still⟩

/-- A delete under a checkpoint, without the run so far. `DropCalls.Delete.act` takes `Backed` only for `made`. -/
theorem covered_act {named read left S : Nat} {p : Checkpoint D R} {lands : Nat → Prop}
    (admitted : Admitted policy t c named read left S p) (made : (t.state left).keys S ≠ .absent)
    (delete : Delete t left S lands) (landed : lands n) : Act policy H d0 t c n := by
  have order := delete.after n landed
  cases held : (t.state n).installed S with
  | some time =>
    have after := delete.erases n landed ⟨time, held⟩
    exact act_of_landed (delete.event n landed) (congrArg Sys.sealed after)
      (.erased S named read left p order admitted.shown admitted.name admitted.dead made ⟨time, held⟩ after)
  | none =>
    have after := delete.discards n landed held
    exact act_of_landed (delete.event n landed) (congrArg Sys.sealed after)
      (.discarded S named read left p order admitted.shown admitted.name admitted.dead made held after)

/-- `made` of a `covered` event holds, once the events before its departure are known to follow their rules. -/
theorem covered_made {named read left S m : Nat} {p : Checkpoint D R} {G : Nat → Ledger Nat R X}
    (admitted : Admitted policy t c named read left S p) (back : Backed H d0 t c) (b : Built H d0 t m G)
    (inside : left ≤ m) : (t.state left).keys S ≠ .absent :=
  admitted.made back b inside

/-- **Each event of an operation is one that the execution allows.** `silent` is `Performs.silent`. -/
theorem Event.act {kind : Kind} (made : Event policy H d0 t c n kind) (silent : ∀ q, (t.state n).ans q = none) :
    Act policy H d0 t c n := by
  cases made with
  | ask question => exact question.act
  | look look => exact look.act
  | answer answer => exact answer.act (silent _)
  | fence shut => exact shut.act
  | repair repaired => exact repaired.act
  | batch sent wrote => exact sent.act wrote
  | packet event still taken => exact act_of_move event still taken.moved
  | note event slot store after =>
    refine act_of_move event (congrArg Sys.sealed after) ?_
    rw [after]
    exact .keeper (.noted _ _ slot store)
  | count raised => exact raised.act
  | declare event fresh base after =>
    refine act_of_move event (congrArg Sys.sealed after) ?_
    rw [after]
    exact .log (.declared _ _ _ fresh base)
  | create event body member store absent after =>
    refine act_of_move event (congrArg Sys.sealed after) ?_
    rw [after]
    exact .keeper (.created _ _ _ body member store absent)
  | key event slot fresh after =>
    refine act_of_move event (congrArg Sys.sealed after) ?_
    rw [after]
    exact .log (.keyed _ _ _ slot fresh)
  | close departed put landed => exact put.act departed landed
  | wake event order head record after =>
    exact act_of_landed event (congrArg Sys.sealed after)
      (_root_.Logkeeper.SealCalls.woke order record.saw head record.reads record.ends record.follows record.key
        record.body record.segment record.base record.source after)
  | endParked event head after =>
    refine act_of_move event (congrArg Sys.sealed after) ?_
    rw [after]
    exact .log (.ended _ _ _ head)
  | movePool event head after =>
    refine act_of_move event (congrArg Sys.sealed after) ?_
    rw [after]
    exact .log (.moved _ _ _ _ head)
  | lose event order head body width enough gone others basis covers after =>
    exact act_of_landed event (congrArg Sys.sealed after)
      (.lost _ _ _ _ _ _ _ order head body width enough gone others basis covers after)
  | annex event head live after =>
    refine act_of_move event (congrArg Sys.sealed after) ?_
    rw [after]
    exact .log (.annexed _ _ head live)
  | covered admitted made delete landed => exact covered_act admitted made delete landed
  | @ended read left version S event order saw erases discards =>
    cases closed : (t.state n).sealed S with
    | some sr =>
      have after := erases ⟨sr, closed⟩
      exact act_of_landed event (congrArg Sys.sealed after) (.finished S read left version order saw ⟨sr, closed⟩ after)
    | none =>
      have after := discards closed
      exact act_of_landed event (congrArg Sys.sealed after) (.closed S read left version order saw closed after)
  | sweep event order walk lost made after =>
    exact act_of_landed event (congrArg Sys.sealed after) (.swept _ _ _ _ order walk lost made after)
  | bytes released gave => exact released.act gave

/-! ## A head write lands at most once -/

/-- Two landings of one head write are one event. `over` is HEAD-CAS, and `raises` holds of each kind of head write.
`SealCalls.Put.once` says it of a seal. Here it holds of an annex, a resume, an end and a move as well. -/
theorem lands_once {G : Nat → Ledger Nat R X} {m version : Nat} {h : Head R} {lands : Nat → Prop}
    (homes : Homes t c) (b : Built H d0 t m G) (over : ∀ e, lands e → c.head e e h version)
    (raises : ∀ e, lands e → (t.state (e + 1)).ver = (t.state e).ver + 1) {e e' : Nat} (one : lands e)
    (two : lands e') (low : e ≤ m) (high : e' ≤ m) : e = e' := by
  have never : ∀ i j, lands i → lands j → i < j → j ≤ m → False := by
    intro i j first second order inside
    obtain ⟨_, _, here⟩ := homes.head i i h version (over i first)
    obtain ⟨_, _, there⟩ := homes.head j j h version (over j second)
    have raised := raises i first
    have later : (t.state (i + 1)).ver ≤ (t.state j).ver :=
      _root_.Logkeeper.LateWrites.version_le (a := inRun t G (i + 1)) (s := inRun t G j) (b.between order inside)
    omega
  rcases Nat.lt_trichotomy e e' with less | same | more
  · exact (never e e' one two less high).elim
  · exact same
  · exact (never e' e two one more low).elim

/-! ## An execution without the premise -/

/-- Operation `op` made event `n`. -/
def Makes (policy : _root_.Logkeeper.QuorumMeet.Policy) (H : ChainHash D R) (d0 : D) (t : Execution W R X)
    (c : CallsAt Nat Nat W R D X) (op : Operation) (n : Nat) : Prop :=
  ∃ kind, kind ∈ kinds op ∧ Event policy H d0 t c n kind

theorem Makes.act {op : Operation} (made : Makes policy H d0 t c op n) (silent : ∀ q, (t.state n).ans q = none) :
    Act policy H d0 t c n := by
  obtain ⟨_, _, event⟩ := made
  exact event.act silent

/-- A birth makes no event. The execution of the database starts there. -/
theorem birth_is_silent : ¬ Makes policy H d0 t c .birth n := by
  rintro ⟨_, inside, _⟩
  simp [kinds] at inside

/-- Nor does the receipt that takes the slot of a database that was never born. -/
theorem retire_is_silent : ¬ Makes policy H d0 t c .retireUnborn n := by
  rintro ⟨_, inside, _⟩
  simp [kinds] at inside

/-- `Performed`, with each event of an operation given as a record of what the code checked and wrote. -/
structure Called (policy : _root_.Logkeeper.QuorumMeet.Policy) (H : ChainHash D R) (d0 : D) (t : Execution W R X)
    (c : CallsAt Nat Nat W R D X) : Prop where
  start : ∃ g, _root_.Logkeeper.NativeRun.Begins H d0 t g
  quiet : ∀ n q k, (t.state n).resp q k = none
  silent : ∀ n q, (t.state n).ans q = none
  hands : ∀ n, n < t.length → Made t c (Makes policy H d0 t c) n

/-- **Logkeeper's half is no premise of its own.** Each theorem over `Performed` takes this. -/
theorem Called.performed (called : Called policy H d0 t c) : Performed policy H d0 t c (Makes policy H d0 t c) where
  start := called.start
  quiet := called.quiet
  silent := called.silent
  hands := called.hands
  events := fun _ n made => made.act (called.silent n)

end

#print axioms Event.act
#print axioms lands_once
#print axioms birth_is_silent
#print axioms Called.performed

end RTDB.System.OperationEvents
