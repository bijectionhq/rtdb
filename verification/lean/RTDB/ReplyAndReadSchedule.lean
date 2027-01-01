import Init

namespace RTDB.FlightReply

/-- Observations of one source poll, before encoding the message. -/
inductive Pull (α : Type) where
  | pending
  | item (value : α)
  | failed
  | ended

/-- FlightAnswer::poll_next forwards exactly one poll, including its continuation. -/
def pollNext {σ α : Type} (source : σ → Pull α × σ) (state : σ) :=
  source state

theorem two_polls {σ α : Type} (source : σ → Pull α × σ) (s : σ)
    (x y : Pull α) (t u : σ) (first : source s = (x, t)) (second : source t = (y, u)) :
    (pollNext source s).1 = x ∧ pollNext source (pollNext source s).2 = (y, u) := by
  simp [pollNext, first, second]

inductive Encoding where
  | rejected
  | single
  | splitMessage

inductive Body (σ : Type) where
  | openStream (source : σ)
  | buffered (source : σ)
  | closed

inductive Output where
  | pending
  | head
  | tail
  | terminal (success : Bool)
  | done

/-- FlightBody::poll_frame consumes the source directly.
An encoding failure has no prefix, and only a nonempty tail needs another turn.
The terminal flag records source success before trailer serialization. -/
def pollFrame {σ : Type} (source : σ → Pull Encoding × σ) :
    Body σ → Output × Body σ
  | .closed => (.done, .closed)
  | .buffered s => (.tail, .openStream s)
  | .openStream s =>
    match source s with
    | (.pending, t) => (.pending, .openStream t)
    | (.item .splitMessage, t) => (.head, .buffered t)
    | (.item .single, t) => (.head, .openStream t)
    | (.item .rejected, _) | (.failed, _) => (.terminal false, .closed)
    | (.ended, _) => (.terminal true, .closed)

theorem tail_before_next_pull {σ : Type} (source : σ → Pull Encoding × σ)
    (s t : σ) (result : source s = (.item .splitMessage, t)) :
    pollFrame source (.openStream s) = (.head, .buffered t) ∧
    pollFrame source (pollFrame source (.openStream s)).2 = (.tail, .openStream t) := by
  simp [pollFrame, result]

theorem terminal_is_last {σ : Type} (source : σ → Pull Encoding × σ)
    (body next : Body σ) (ok : Bool)
    (h : pollFrame source body = (.terminal ok, next)) :
    pollFrame source next = (.done, .closed) := by
  cases body with
  | closed | buffered => simp [pollFrame] at h
  | openStream s =>
    simp only [pollFrame] at h
    split at h <;> cases h <;> rfl

end RTDB.FlightReply

namespace RTDB.PendingRead

/-- One key under Pending::join's lock.
An expired weak handle can still have a registration awaiting cleanup.
A live entry counts readers beyond the first. -/
inductive Entry where
  | vacant
  | expired (id : Nat)
  | live (id extra : Nat)

def join (fresh : Nat) : Entry → Entry
  | .vacant | .expired _ => .live fresh 0
  | .live id n => .live id (n + 1)

def leave : Entry → Entry
  | .vacant => .vacant
  | .expired id => .expired id
  | .live id 0 => .expired id
  | .live id (n + 1) => .live id n

/-- Registration::drop compares allocation identity even for equal keys. -/
def retire (old : Nat) : Entry → Entry
  | .vacant => .vacant
  | .expired id => if id = old then .vacant else .expired id
  | .live id n => if id = old then .vacant else .live id n

theorem one_reader_leaving_preserves_shared_read (fresh id n : Nat) :
    leave (join fresh (.live id n)) = .live id n := rfl

theorem last_reader_then_replacement (old fresh : Nat) (distinct : fresh ≠ old) :
    retire old (join fresh (leave (.live old 0))) = .live fresh 0 := by
  simp [leave, join, retire, distinct]

end RTDB.PendingRead
