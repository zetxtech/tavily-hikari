---
status: accepted
---

# Authorize credits before concurrent upstream calls

Supersedes the same-account serialization constraint in ADR 0011.

The billing subject is resolved and pinned before admission. A short SQLite immediate transaction
reads committed usage, pending billing entries, and outstanding credit reservations; it inserts
a new reservation only when the projected usage fits the existing quota windows. The local
billing mutex is released before sending the upstream request. REST and MCP use the same
authorization path, while MCP session ordering and other existing request limits remain independent.

## Settlement and recovery

- A successful response transfers its reservation to the pending billing ledger in the same
  transaction that records the request. Existing settlement applies actual credits, and the
  transfer receipt makes retries of that local operation idempotent.
- Known unsuccessful outcomes release the reservation. In-flight reservations are renewed and
  abandoned reservations expire after fifteen minutes; a local reservation is not proof of an
  upstream charge.
- Fixed-cost search requests can be authorized exactly. Automatic search-depth selection reserves
  the higher search tier. Variable-cost operations retain their existing estimates and actual
  usage reconciliation; an upstream charge above an estimate is still recorded.
- Credit admission is coordinated by the shared SQLite database, not process-local mutexes.
  All instances sharing that database must run the reservation-aware implementation.
- No external cache, message broker or API change is required.
