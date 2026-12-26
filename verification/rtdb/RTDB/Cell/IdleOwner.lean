import Std

namespace RTDB.Cell.IdleOwner

/-- The cursor is covered by the live archive and the request reaches beyond it. -/
def eligible (terminal : Bool) (home after applied through : Nat) : Prop :=
  terminal = false ∧ home ≤ after ∧ after ≤ applied ∧ applied < through

def advances (applied : Nat) (mark : Option Nat) : Prop :=
  ∃ position, mark = some position ∧ applied < position

def mayRetry (peerIo : Bool) (tried attempts : Nat) : Prop :=
  peerIo = true ∧ tried + 1 ≤ attempts

theorem a_remote_refresh_crosses_the_cursor (terminal : Bool) (home after applied through : Nat)
    (mark : Option Nat) (request : eligible terminal home after applied through) (fresh : advances applied mark) :
    ∃ position, mark = some position ∧ home ≤ after ∧ after < position := by
  obtain ⟨_, lower, upper, _⟩ := request
  obtain ⟨position, atMark, higher⟩ := fresh
  exact ⟨position, atMark, lower, Nat.lt_of_le_of_lt upper higher⟩

theorem a_retry_spends_one_remaining_attempt (peerIo : Bool) (tried attempts : Nat)
    (allowed : mayRetry peerIo tried attempts) :
    attempts - (tried + 1) < attempts - tried := by
  unfold mayRetry at allowed
  omega

end RTDB.Cell.IdleOwner
