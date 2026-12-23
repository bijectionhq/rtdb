# Chains that need their account

This is a proposal, and nothing in it is built.
It changes signed bytes and refuses callers that are admitted today, so the owner decides.
It comes from reading the source.

## The way round today

A caller can present a capability chain together with an account, and RTDB then asks the identity provider again before each page ([trust](trust.md)).
Nothing in the chain says that it needs the account.
Once the account is withdrawn, the same caller presents the same chain without it and is admitted by the key alone.

- Without the account the audience is asked for the chain's first delegated key. So the way is open where the audience is open or names that key too, and in the calls that ask no audience ([access tables](access-tables.md)).
- Who holds a leaf keeps it for at most 5 minutes. Who holds a delegated key signs new leaves until the earliest delegation ends, and RTDB has no upper limit for a delegation.
- An operator can only remove or rotate the grant root, which ends every chain of that root. `RevokePrincipal` does not help.

## The three parts

**1. A link may name the account it needs.**
A delegation or a leaf carries an optional digest of the account: issuer and subject, or realm, local name and incarnation.
Once a link names one, every later link carries the same one.
RTDB admits such a chain only if the login proved exactly that account, on every listener and for every chain inside a stream.

**2. An account beside a chain that names none is refused.**
Otherwise an issuer that sends both believes in a tie that does not exist.
A chain that names no account is admitted by its key, as today, when no account is presented.

**3. A delegation has an upper limit.**
RTDB refuses a delegation that ends later than this after the moment of admission, as it does for a leaf.
**The number is the owner's.** Suggestion: 1 hour.
Bijection's delegations live 5 minutes, so it leaves them room for an outage of the service that signs them, and it bounds what a stolen delegated key is worth to a time in which somebody can act.
This part helps chains without an account too, and it can be built alone.

## What breaks

| Part | Who notices |
|---|---|
| 1 | Nobody, until a link names an account. The bytes of a link without one stay as they are. A build before this refuses a link that names one |
| 2 | A caller that sends an account and a chain together. Bijection's RTDB client sends one or the other. Its lakehouse gateway has settings for both and sends both if both are set |
| 3 | An issuer whose delegations live longer than the limit |

## The order

1. Upgrade every node, follower, worker and Control process of the cell to a build that reads the new field.
2. Let the issuers name the account in the chains whose callers present one, and shorten delegations below the limit.
3. Turn on parts 2 and 3.
4. Do not go back to an earlier build while such chains are in use: it refuses them. Nobody gains access by it.

## The test

One account and one chain, whose audience is open.

| Step | Today | With the proposal |
|---|---|---|
| Log in with account and chain, read | admitted | admitted if the chain names this account |
| The provider withdraws the account, read again after the proof has aged | refused | refused |
| Present the same chain without the account | **admitted** | refused, because the chain names an account |
| Present it with another account | **admitted** | refused |
| Present a chain that names no account, without an account | admitted | admitted |

The third row is the way round.
`rtdb_auth::test_issuer` can already withdraw an account in a test.
