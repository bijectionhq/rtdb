# Proposal: an operator can list and withdraw reaction enrollments

**This is a proposal. None of it is built.** It was written on 2026-12-23 from the source.

## What happens today

- Only the principal that enrolled a reaction can advance, repartition or withdraw it. Nobody else can list it.
- An enrollment outlives the rights of its principal. If the key of that principal is lost or revoked, its enrollment stays.
- The enrollment keeps its place among the 256 of the database, and its wakes wait.
- A keyed enrollment on a declared column fixes that column for every writer, so the table cannot be dropped and the column cannot change.
- Where no credential of that principal can be issued again, no call ends the enrollment.

## Two calls on the operator listener

1. **`ListReactionEnrollments`** names a database and answers one entry for each enrollment: its id, its table, the digest of the principal that enrolled it, and the number of its wakes, armed and fired.
   It gives no place and no row key, since a place can name a customer.
2. **`WithdrawReactionEnrollment`** names the database, the id and the digest that the operator saw in the list, and says what happens to the wakes that are still owed: `Refuse` or `GiveUp`, as a withdrawal by the principal does.
   Another digest under that id is refused, so an id that was enrolled again is not withdrawn by mistake.

**Authority.** Both need unrestricted authority over the database and a live permit of a named operator, as the forced fence swap does.
No data token gets either call.

**How it takes effect.** The withdrawal is an ordered record of the database's writer. It uses the same edit as a withdrawal by the principal, so replay, forks and the deadline index need no new rule.
The rule that only the enroller withdraws keeps its one exception in that record, which names the operator.

**Audit.** The record keeps the operator, the enrollment id, the digest of the principal, the choice for owed wakes and the number of wakes given up.
A list is audited by the listener and writes nothing to the database.

## For the owner to decide

- Whether an operator may give up owed wakes at all. Without that, an enrollment with a wake that nobody can settle stays for ever. I recommend that he may, because the choice is explicit and recorded.
- Whether the record is a new control record or a field on the present edit. Either changes a stored schema, so it has to wait for the decision on [schema admission](schema-admission-proposal.md).
