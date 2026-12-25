# Design: Postgres machine-ID leasing (`PgIdGenerator`)

**Status:** Implemented in v0.2.0; relocated to its own crate in v0.3.0;
handoff floor and clock-skew guard (§6.5–§6.6) implemented in v0.4.0
**Crate:** `snowdrop-id-postgres`
**Scope:** `snowdrop-id-postgres/src/lib.rs`

This document explains how `PgIdGenerator` and `PgMachineIdLease` assign a
unique machine ID to each generator instance out of a shared Postgres
database, why the design is shaped the way it is, and which failure modes it
does and does not defend against.

---

## 1. Purpose

A Snowdrop generator stamps a 10-bit **machine ID** (`0..=1023`) into every
ID. The core uniqueness guarantee — no two generators ever produce the same
ID — holds only if **every concurrently active generator in an ID space has a
distinct machine ID** (SPEC §5.1). Assigning those IDs is out of scope for the
spec; this module is one batteries-included way to do it.

The design goal is a **no-footgun-by-default** module: a service with a
Postgres database it already talks to should get correct, unique machine IDs
by handing us a connection pool and nothing else — no static per-replica
configuration, no coordination service, no operational sharp edges that only
show up under a pooler, or under a failover that keeps every acknowledged
commit (§6.7).

The safety property everything below serves:

> **Invariant S.** At no wall-clock instant do two live generators in the same
> ID space hold the same machine ID.

Violating S can produce duplicate IDs, which is the one thing the module
exists to prevent.

S alone is not enough, because a machine ID passes from holder to holder over
time. Every ID carries the holder's timestamp window, so a new holder that
issues in a window an earlier holder of the same machine ID already issued in
can repeat that holder's `(timestamp, machine ID, sequence)` triples without
any two holders ever being live at once. The second property:

> **Invariant H (handoff).** Every ID a holder issues under a machine ID lies in
> a timestamp window strictly later than every window in which any earlier
> holder of that machine ID issued IDs.

S is about concurrent holders and is preserved by deadlines and self-poison
(§6.1). H is about successive holders and is preserved two ways: a holder that
dies is separated from its successor by the deadline gap and a floor taken from
the database clock at the claim (§6.3, §6.5), and a holder that releases
gracefully hands its successor an explicit floor (§6.5). Both rely on every
holder's clock agreeing with the database's, which the skew guard enforces
(§6.6), and on the database keeping every commit it acknowledges, which the
module cannot enforce and the deployment must provide (§6.7).

---

## 2. Why not Postgres advisory locks

The v0.1 approach (and the obvious one) was `pg_try_advisory_lock`: a
dedicated session holds a session-level advisory lock whose key encodes the
machine ID; the lock *is* the lease, and the server releases it when the
session ends. We are replacing it because it is a portability footgun:

- **Session affinity breaks under connection poolers.** `pgBouncer` in
  `transaction` or `statement` pooling mode hands a different backend to each
  transaction. A session-level advisory lock lands on whatever backend served
  the `SELECT pg_try_advisory_lock(...)` call and is released the instant that
  backend returns to the pool. It only works in `session` pooling mode — the
  mode operators disable to get pooling's benefits.
- **The dedicated-connection requirement is itself the footgun.** Advisory
  locking forces the generator to own a persistent `PgConnection` (not a
  pool), because the lock and the connection are the same lifetime. That
  persistent connection is what breaks across poolers, failovers, and restarts.
- **Cluster topologies.** Advisory locks are node-local server state; they do
  not replicate. Any primary failover silently drops every lease.

A lease **table** inverts all of this: every operation is a single autocommit
statement with **no session state**, so it works under any pooling mode and
survives a failover that keeps every acknowledged commit (the lease is just a
row, replicated like all data; §6.7 covers replication that can lose one). It
also lets the generator use the caller's ordinary `PgPool` instead of owning
a dedicated connection — the single biggest deployability win here.

The cost we take on: a table lease is **timeout-based**, so it can falsely
declare a live-but-slow worker dead. Section 6 is entirely about making that
safe.

---

## 3. The lease table

```sql
CREATE TABLE "public"."snowdrop_machine_id_leases" (  -- schema is configurable
    machine_id        SMALLINT PRIMARY KEY,            -- 0..=1023, prepopulated
    claimed_at        TIMESTAMPTZ,                     -- identity / fencing source
    reclaimable_after TIMESTAMPTZ,                     -- liveness: steal once NOW() passes this
    issued_through_ms BIGINT                           -- handoff floor: Unix ms (§6.5)
) WITH (fillfactor = 70);
```

The table name is **fixed** and `snowdrop_`-prefixed, so it is collision-safe in
a shared schema. It lives in the connection's **`public`** schema by default —
so a lease needs only create-table rights, not `CREATE`-on-database for a
dedicated schema. The **schema** (not the table name) is configurable via
`schema_name(..)`, quoted so reserved words work; a non-`public` schema gives an
isolated ID space and can hold future tables without new config. All identifiers
are emitted quoted (`"schema"."snowdrop_machine_id_leases"`).

Four columns, three responsibilities cleanly split:

- **`claimed_at`** — set once when a lease is claimed, **never touched by
  heartbeats**. Stable for the life of a lease, rotates only when the row is
  re-claimed. This is the fencing source (§5).
- **`reclaimable_after`** — the **holder-declared death deadline**. As long as
  the holder heartbeats, it keeps pushing this into the future. When the holder
  stops, `NOW()` eventually passes it and the row becomes claimable.
- **`issued_through_ms`** — the **handoff floor** (§6.5): a Unix-millisecond
  instant lying in or after the last timestamp window in which any holder that
  released this row gracefully issued IDs. Written only by a release, it only
  ever rises, and it outlives every claim of the row. `NULL` means no floor
  has been recorded. It is an absolute instant rather than a window number, so
  it does not depend on the generator's epoch.

`fillfactor = 70` leaves free space in each page so `UPDATE`s (which touch only
non-indexed columns) qualify for HOT updates
and never bloat the primary-key index. Marginal at 1024 rows, but free and
correct-minded.

### 3.1 The inversion: liveness is declared, not judged

The important decision. A naive lease table stores `last_heartbeat_at` and the
**claimer** decides who is dead:

```sql
WHERE last_heartbeat_at <= NOW() - INTERVAL '30 minutes'   -- constant in the claimer
```

That embeds a **cluster-wide constant** in every claimer. All workers must
agree on it, and *changing* it is a hazardous migration: during a rollout, a
worker using a shorter threshold can declare a slow-but-alive worker (still
inside its own longer self-poison window) dead, steal its machine ID, and break
invariant S.

Instead we store `reclaimable_after`, written by the **holder** using the
holder's *own* timing:

```sql
WHERE reclaimable_after IS NULL OR reclaimable_after <= NOW()   -- no constant
```

Consequences:

1. **Per-worker timing is safe.** Each lease carries its own expiry; a claimer
   never applies its own policy to another worker's lease.
2. **Timing changes roll out safely.** Worker X is stealable only after the
   instant X itself wrote, and X self-poisons just before that instant (§6).
   Mixed timings across the fleet are always safe.
3. **The boot-loop special case disappears** (§4.2): a short initial deadline
   pushed out by the first heartbeat covers it, so the claim predicate is a
   single clause with **zero policy constants**.

What we give up: the global upper bound on how long a dead worker's machine ID
stays locked is now whatever deadline the holder last wrote. With the fixed
`reclaim_ttl`, that is simply 30 min. The concern only becomes real once the
TTL is tunable (§10), where a builder-enforced `max_ttl` restores the bound;
either way the blast radius is a single self-inflicted machine ID, never a fleet
problem.

---

## 4. Operations

Durations are bound as **integer seconds** (`clock_timestamp() + $n * INTERVAL '1
second'`) and instants as **integer Unix milliseconds** (the handoff floor, and
the database clock samples of §6.6), so the only values crossing the Rust
boundary are `i16` (machine_id) and `i64` (fencing token, seconds counts, Unix
ms). No `sqlx/time`, no interval type, no extra `sqlx` feature.

Converting between the two representations in SQL:

- **instant → Unix ms:** `(EXTRACT(EPOCH FROM …) * 1000)::bigint`. This is
  used only where the result is compared against the multi-second skew
  tolerance (clock samples, release parking), so sub-millisecond rounding is
  irrelevant (contrast the fencing token, which must be exact, §5).
- **Unix ms → instant:** `TIMESTAMPTZ 'epoch' + $n * INTERVAL '1 millisecond'`,
  which is exact.

### 4.1 Provisioning (opt-in)

The builder creates nothing by default — creating a table needs DDL rights, and
a non-`public` schema needs `CREATE` on the database, which many roles lack.
Provisioning is opt-in and split by concern, so it serves migration and
declarative (e.g. Atlas) workflows that manage schema and seed data
separately:

- **`auto_provision(true)`** — creates the schema (only when non-`public`), the
  table, and the 1024 seed rows on boot. This is the *concurrent* path (N
  instances at once), so its DDL is race-safe: each `CREATE` runs in its own
  `BEGIN … EXCEPTION` sub-block that swallows both the already-committed error
  (`duplicate_schema` / `duplicate_table`) and the `unique_violation` a
  simultaneous creator hits on the `pg_namespace` / `pg_class` unique index, so a
  first-boot fan-out of N instances all succeed. It also adds any column a
  pre-v0.4.0 table lacks (which, like any `ALTER TABLE`, needs the role to own
  the table). Upgrading the table does not make a mixed fleet safe: a v0.3
  holder neither writes nor honors the floor, so v0.3 and v0.4 holders must
  not share a lease table.
- **`schema_sql()`** — idempotent DDL (`CREATE SCHEMA IF NOT EXISTS` when
  non-`public`, `CREATE TABLE IF NOT EXISTS`) for a *one-time* migration. Not
  race-safe — it is meant to run once, which keeps it simple. Additive column
  changes append `ALTER TABLE … ADD COLUMN IF NOT EXISTS`, so re-running it
  upgrades an older table (destructive changes still need real migrations).
  v0.4.0 appends one, for `issued_through_ms`.
- **`seeding_sql()`** — idempotent `INSERT … generate_series(0,1023) ON CONFLICT
  (machine_id) DO NOTHING`. Run after `schema_sql()`; safe to re-run and safe
  under concurrency.

All three build the table from one shared column definition, so the shape can't
drift between the race-safe and migration forms. The schema name **cannot be a
bound parameter**, so it is validated (single `[A-Za-z0-9_]` identifier, ≤63
bytes) and emitted **quoted** — which both blocks injection and lets reserved
words work.

The race-safe `auto_provision` DDL, then the separate seed:

```sql
DO $$
BEGIN
    BEGIN
        CREATE SCHEMA "app";                   -- only when non-public
    EXCEPTION WHEN duplicate_schema OR unique_violation THEN NULL;
    END;
    BEGIN
        CREATE TABLE "app"."snowdrop_machine_id_leases" (
            machine_id        SMALLINT PRIMARY KEY,
            claimed_at        TIMESTAMPTZ,
            reclaimable_after TIMESTAMPTZ,
            issued_through_ms BIGINT
        ) WITH (fillfactor = 70);
    EXCEPTION WHEN duplicate_table OR unique_violation THEN NULL;
    END;
    -- Upgrade a pre-v0.4.0 table. Checked first so a steady-state boot takes
    -- no ACCESS EXCLUSIVE lock; concurrent upgraders serialize on the ALTER's
    -- lock, and IF NOT EXISTS turns the loser into a no-op.
    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = '"app"."snowdrop_machine_id_leases"'::regclass
          AND attname = 'issued_through_ms' AND NOT attisdropped
    ) THEN
        ALTER TABLE "app"."snowdrop_machine_id_leases"
            ADD COLUMN IF NOT EXISTS issued_through_ms BIGINT;
    END IF;
END $$;

INSERT INTO "app"."snowdrop_machine_id_leases" (machine_id)
SELECT generate_series(0, 1023) ON CONFLICT (machine_id) DO NOTHING;
```

### 4.2 Claim

Wrapped in an explicit `READ COMMITTED` transaction so the caller's database
default (which we do not own) cannot silently make it `SERIALIZABLE` and throw
spurious serialization failures. The isolation level is set **per transaction**
(a `SET TRANSACTION ISOLATION LEVEL READ COMMITTED` as the transaction's first
statement), never `SET SESSION` — session-scoped state is exactly what breaks
under transaction pooling.

A CTE picks the lowest free row and claims it; the outer `SELECT` also reports
whether the table has any seed rows, so a caller can tell "nothing claimed
because the table is empty" from "…because every machine ID is leased" — in one
statement, always returning exactly one row.

```sql
BEGIN;
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

WITH candidate AS (
    SELECT machine_id
    FROM "public"."snowdrop_machine_id_leases"
    WHERE machine_id BETWEEN 0 AND 1023
      AND (reclaimable_after IS NULL OR reclaimable_after <= NOW())
    ORDER BY machine_id ASC           -- lowest free machine ID → shortest base62 strings
    LIMIT 1
    FOR UPDATE SKIP LOCKED            -- concurrent claimers never pick the same row
),
claimed AS (
    UPDATE "public"."snowdrop_machine_id_leases"
    SET claimed_at        = clock_timestamp(),
        reclaimable_after = clock_timestamp() + $1 * INTERVAL '1 second'   -- $1 = bootloop grace (~60s)
    WHERE machine_id = (SELECT machine_id FROM candidate)
    RETURNING machine_id,
              to_char(claimed_at AT TIME ZONE 'UTC', 'YYYYMMDDHH24MISSMS')::bigint AS fencing_token,
              issued_through_ms
)
SELECT (SELECT machine_id FROM claimed)        AS machine_id,     -- NULL if nothing claimed
       (SELECT fencing_token FROM claimed)     AS fencing_token,
       (SELECT issued_through_ms FROM claimed) AS issued_through_ms,  -- handoff floor (§6.5)
       EXISTS (SELECT 1 FROM "public"."snowdrop_machine_id_leases"
               WHERE machine_id BETWEEN 0 AND 1023) AS seeded,
       (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint AS db_now_ms;  -- skew sample (§6.6)

COMMIT;
```

- **`FOR UPDATE SKIP LOCKED`** is the work-queue idiom: two workers booting
  together lock disjoint rows and never collide; no deadlocks. The pick-in-a-CTE-
  then-update shape behaves identically to a scalar subquery.
- **`ORDER BY machine_id ASC`** is required, not incidental: without it
  `LIMIT 1` returns an arbitrary eligible row (heap order, which drifts after
  updates and vacuum). The spec makes "low machine IDs → shorter base62
  strings" a real property, so we hand out the lowest free machine ID deterministically.
- **`machine_id BETWEEN 0 AND 1023`** guards against out-of-range rows a
  caller-managed table might hold, so a claimed machine ID always fits `MachineId`.
- **The result row** maps to three outcomes: `machine_id` non-NULL → claimed;
  else `seeded = false` → `PgLeaseError::TableNotSeeded`; else → every machine ID held →
  `PgLeaseError::NoMachineIdAvailable`. (A missing table is a separate
  relation-does-not-exist database error.)
- **`clock_timestamp()`, not `NOW()`,** for everything the claim writes and
  samples. `NOW()` is the transaction's start time, which precedes the
  statement by at least one round trip; `clock_timestamp()` is when the
  statement actually runs, after the worker's `t0` (§6.6). That ordering is
  what lets the worker anchor its own deadlines at `t0` and still poison
  before the database deadline (§6.4, invariant 4), and it keeps the clock
  sample inside the round trip the worker brackets. The candidate predicate
  keeps `NOW()`: an earlier "now" can only make a row look claimable later.
- **`issued_through_ms`** is the row's handoff floor; the new holder seeds its
  generator from it and from `db_now_ms` (§6.5).
- **`db_now_ms`** is the database clock sample for the skew guard (§6.6). What
  a skewed or inconclusive sample does to the claim is in §6.6's table: in
  `build()` a skewed claim is released at once (no floor of its own) and
  `PgLeaseError::ClockSkew` returned; a background re-claim keeps the row but
  does not issue until a sample is verified.

### 4.3 Heartbeat

Pushes the deadline out to the full TTL, **fenced** on `claimed_at` so a zombie
whose lease was already stolen cannot resurrect it.

```sql
UPDATE "public"."snowdrop_machine_id_leases"
SET reclaimable_after = clock_timestamp() + $1 * INTERVAL '1 second'   -- $1 = reclaim TTL (~1800s)
WHERE machine_id = $2
  AND to_char(claimed_at AT TIME ZONE 'UTC', 'YYYYMMDDHH24MISSMS')::bigint = $3
RETURNING (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint AS db_now_ms;  -- skew sample (§6.6)
```

**No row returned ⇒ the lease was stolen** (someone re-claimed the row, so
`claimed_at` and thus the fencing token changed). The worker poisons and
re-claims a fresh machine ID. A row returned ⇒ the row is renewed, and the skew
check (§6.6) on `db_now_ms` decides what the worker records:

- **Verified:** once the transaction's `COMMIT` succeeds (the row returned by
  `RETURNING` is not yet durable), record a new local expiry, anchored at the
  worker's `t0` (§6); clear any skew poison; next heartbeat after the full
  interval. If the `COMMIT` fails, the renewal rolled back: treat it as a
  transient error and record nothing.
- **Skewed:** the lease is still held (the database renewed it), but the worker
  records **no** local expiry and poisons generation with
  `PgGenerateError::ClockSkew` until a later sample is verified. The next
  heartbeat comes after the transient-error backoff (30 s) rather than the
  full interval, so generation resumes soon after the clock is corrected.
- **Inconclusive** (the round trip was too slow to judge): treated like a
  transient error — no local expiry recorded, skew state unchanged, retry
  after the 30 s backoff.

### 4.4 Release (best-effort, on drop)

`Drop` cannot `await`, and blocking the runtime in `Drop` is worse than the
problem it solves, so release is **fire-and-forget**: spawn a detached task
that runs the fenced release and let it race the runtime shutdown.

Release is never a correctness *requirement*: if it does not land, the row
stays held until its deadline, and the deadline gap preserves invariant H just
as it does for a crash (§6.3). But a release that *does* land makes the machine
ID claimable at once, so it must carry the **handoff floor** — an instant at or
after the last window this holder issued in (§6.5, which also defines how the
value is computed) — or the next holder could repeat this holder's IDs.

```sql
UPDATE "public"."snowdrop_machine_id_leases"
SET issued_through_ms = GREATEST(issued_through_ms, $3),   -- $3 = this holder's floor; may be NULL
    claimed_at        = NULL,
    reclaimable_after = CASE                               -- park a far-future floor (§6.6)
        WHEN GREATEST(issued_through_ms, $3)
             > (EXTRACT(EPOCH FROM NOW()) * 1000)::bigint + $4   -- $4 = skew tolerance (ms)
        THEN TIMESTAMPTZ 'epoch' + GREATEST(issued_through_ms, $3) * INTERVAL '1 millisecond'
        ELSE NULL                                          -- claimable at once
    END
WHERE machine_id = $1
  AND to_char(claimed_at AT TIME ZONE 'UTC', 'YYYYMMDDHH24MISSMS')::bigint = $2;
```

- **`GREATEST` keeps the floor monotonic.** Postgres's `GREATEST` ignores
  `NULL`s, so a release that carries no floor (in practice only a `build()`
  that failed the skew check, §6.5) leaves its predecessor's floor intact, and
  a release carrying a lower floor (say, from a holder that issued nothing
  beyond its seed's window) cannot lower it. Overwriting instead would let a
  quick claim-and-release erase the floor and reopen the duplicate. Every `SET`
  expression reads the row's *old* values, so both `GREATEST`s see the same
  pre-update floor. `$3` and `$4` are bound as `Option<i64>` and `i64`, so
  their types are explicit to Postgres even when `$3` is `NULL`.
- **Normally the row is claimable at once**, with the floor riding along. Only
  a floor more than the skew tolerance ahead of the database clock — evidence
  that this holder's clock ran fast (§6.6) — parks the row until the database
  clock reaches the floor, so no successor inherits a long wait.

Fencing matters here too: a zombie must not release a row another worker now
holds. And **each claim is released at most once**: by the lease's `Drop`, or,
for a claim `build()` rejects on skew, by `build()` itself before any lease
exists. A second release of the same claim could land after a fresh re-claim
that happened to get the same token (§5) and free a live holder's row.

---

## 5. The fencing token

A fencing token distinguishes one claim of a row from a later claim of the same
row. Ours is **`claimed_at`**, but transformed so it never crosses into Rust as
a date type. The token is **opaque to Rust**: the worker stores whatever the
claim returns and passes it back verbatim; only Postgres ever interprets it.

```sql
to_char(claimed_at AT TIME ZONE 'UTC', 'YYYYMMDDHH24MISSMS')::bigint
```

- Maps to Rust **`i64`** — no `sqlx/time` dependency, no extra column.
- `YYYYMMDDHH24MISSMS` is 17 digits (millisecond resolution), max ~`1.7e16`,
  comfortably inside `i64`. (`US`/microseconds would be 20 digits and overflow.)
- `AT TIME ZONE 'UTC'` makes it independent of the session `TimeZone` GUC —
  essential under a pool where sessions may differ; otherwise the same instant
  renders to different strings.
- Exact and Postgres-version-independent (a string of digits cast to `bigint`;
  no float).
- Millisecond resolution is ample. A *steal* follows the previous claim by at
  least the bootloop grace (~60 s), and concurrent claimers get different rows
  via `SKIP LOCKED`. After a graceful release the next claim can follow within
  milliseconds; `claimed_at` comes from `clock_timestamp()` (§4.2), so it
  follows the release on the database clock, but two claims could in principle
  still share a millisecond and so a token. That is harmless because the
  releaser is finished with its token: it aborted its heartbeat task before
  releasing, and each claim is released at most once (§4.4). Nothing therefore
  keys on the token *locally* — claim changes are tracked by a local claim
  number (§6.5). A worker's own heartbeats never touch `claimed_at`, so its
  token is stable for the lease's life.
- Fencing tokens are **never compared across workers** — a worker only ever
  checks its own token against its own row — so even a future change to this
  format cannot break a mixed-version fleet.

**Rejected alternatives:** `extract(epoch …)::float8` (µs epochs sit at the
edge of a double's mantissa — not reliably exact); `extract(epoch …)::numeric`
(exact only on PG 14+, needs a documented minimum version); `xmin` (rewritten
to `FrozenTransactionId` by `VACUUM FREEZE`, silently changing a live lease's
token); a dedicated counter column (rejected to avoid a fourth column when
`claimed_at` already serves).

### 5.1 Why fencing alone is not enough

The fencing token only protects **writes to the lease table**. It does **not**
protect **ID generation**, which never touches the database. So on its own the
token buys only *detection latency of one heartbeat interval* — a worker whose
lease was stolen keeps generating under the stolen machine ID until its next heartbeat
fails. Closing that gap is self-poisoning (§6). Fencing **detects** a lost
lease; self-poison **prevents generation** while it is in doubt. Both are
required.

---

## 6. Timing and the safety invariant

### 6.1 Self-poison is the mechanism that preserves invariant S

A timeout lease can falsely declare a live-but-slow worker dead. The only
defense is that the worker itself **stops generating before anyone may steal
its machine ID**:

> On every successful claim/heartbeat, record a local expiry. `generate()`
> refuses (poisons) once the worker cannot prove its lease is still fresh.

Two clocks are in play, and separating them is what makes this correct:

- **The steal decision is DB-clock-only.** `reclaimable_after` and the `NOW()`
  it is compared against are both the DB server's clock, so *whether B may
  steal* has no cross-worker skew.
- **The self-poison decision is the worker's local clock**, measuring elapsed
  time since its last confirmed heartbeat. The worker cannot consult the DB on
  every `generate()`, so this is unavoidable — but it is the *only* place
  worker-vs-DB skew enters.

Safety reduces to one inequality:

```
self_poison_after  +  2 × max_clock_skew  +  one window  ≤  reclaim_ttl
```

(§6.4 derives it, as invariants 3 and 4. Confirmation, §6.6, judges each ID by
its value, so no term for generation in flight is needed.)

We guarantee it structurally by **deriving** the self-poison threshold rather
than exposing it: `self_poison_after = reclaim_ttl − poison_margin`.

### 6.2 The numbers

| Parameter               | Value   | Where it lives                   |
|-------------------------|---------|----------------------------------|
| `heartbeat_interval`    | 10 min  | worker-local (timer)             |
| `reclaim_ttl`           | 30 min  | written into `reclaimable_after` |
| `self_poison_after`     | 25 min  | worker-local (= ttl − margin)    |
| `poison_margin`         | 5 min   | worker-local                     |
| first-heartbeat delay   | 20 s    | worker-local (timer)             |
| bootloop grace          | 60 s    | written at claim                 |
| bootloop self-poison    | 45 s    | worker-local (fresh claim)       |
| heartbeat retry backoff | 30 s    | worker-local (timer)             |
| `max_clock_skew`        | 5 s     | worker-local check; bound into release (§6.6) |

**All of these are fixed constants** — no timing knobs are exposed. The
timing surface is deliberately deferred until real-world use tells us what (if
anything) needs tuning (§10, Future work).

Heartbeat ≈ TTL/3 tolerates ~2 missed beats before the deadline, which absorbs
transient DB errors without any special-case retry logic — a blip is just an
unpushed deadline, and the age model already accounts for it.

### 6.3 Self-poison must survive VM suspend

`Instant` (CLOCK_MONOTONIC on Linux) **freezes during VM suspend**, while the
DB's wall clock keeps advancing. A VM suspended past its deadline would resume
believing its lease is fresh, generate, and collide with whoever stole it. So
the worker measures lease age against **both** clocks and poisons if **either**
exceeds the budget:

- monotonic (`Instant`) — catches wall-clock *backward* adjustments;
- wall (`SystemTime`) since last confirmed heartbeat — catches suspend and
  *forward* jumps.

Residual trusted assumption: the **DB server's clock** is the shared reference.
A large *forward* jump there could free live leases early, so the database node
needs ordinary NTP discipline. This is the same class of assumption as the
SPEC §5.3 restart hazard.

**The deadline gap preserves invariant H when a holder dies.** A holder stops
issuing at its self-poison deadline, and its row becomes claimable only at the
database deadline, `poison_margin` later (5 min; 15 s for a fresh claim that
never heartbeated). A successor therefore claims at least that long after the
dead holder's last ID, and the database-derived part of its seed (§6.5) keeps
its timestamp windows strictly later than the dead holder's — provided the dead
holder's clock was within `max_clock_skew` of the database when its deadline
was set, which the skew guard (§6.6) ensures. §6.4 (invariant 4) checks the
arithmetic against the thinnest gap. A holder that releases gracefully opens no
such gap, which is what the release floor (§6.5) is for.

### 6.4 Invariants among the fixed timings

Because these ship as fixed constants, the relationships below are properties we
verify once with `const` assertions at compile time, not runtime validation:

1. `first_heartbeat_delay (20 s) < bootloop_grace (60 s)` — a healthy worker
   extends its deadline before the row is stealable.
2. `heartbeat_interval (10 min) ≤ self_poison_after / 2 (12.5 min)` — a single
   missed beat must not poison you.
3. `self_poison_after (25 min) < reclaim_ttl (30 min)` by `poison_margin`
   (5 min) — the core inequality of §6.1. The same derivation as invariant 4
   shows the margin needs only `2 × max_clock_skew` plus one window (≈ 11 s);
   confirmation removes the in-flight term (§6.6), so 5 min is generous.
4. `2 × max_clock_skew (10 s) + one window (1.024 s) ≤ bootloop_grace −
   bootloop_self_poison (15 s)` — even the thinnest deadline gap separates a
   dead holder's windows from its successor's (§6.3). Let `b` be the database
   time at which the dead holder's claim wrote its deadline (via
   `clock_timestamp()`, after the worker's `t0`). The holder uses no ID whose
   window ends after its wall deadline, `t0` + 45 s read on a clock at most T
   ahead of the database (confirmation, anchoring at `t0`, and the verified
   sample, §6.6): every window it used ends by `b + T + 45 s`. The successor claims at database time
   `d ≥ b + 60 s` and is seeded at `d − T − 1024 ms`; it issues only in windows
   after the seed's, which start later than `d − T − 1024 ms ≥ b + 60 s − T −
   1.024 s`. That is no earlier than the end of the dead holder's last window
   when `60 − T − 1.024 ≥ 45 + T`, which is this inequality. The successor's
   own clock does not appear: the seed bounds it. No latency or in-flight term
   appears either: deadlines are anchored before the statement, and
   confirmation judges an ID by its value, not by when it was stamped (§6.6).

The const assertions in the code also cover the orderings
`first_heartbeat_delay (20 s) < bootloop_self_poison (45 s) < bootloop_grace
(60 s)`, which invariant 1 and the §6.2 table imply.

When timing becomes configurable (§10) these graduate into builder-time
validation, plus a `max_ttl` cap to bound how long a dead worker can squat a
machine ID (§3.1).

### 6.5 The handoff floor (graceful release)

**The hazard.** A graceful release makes a row claimable at once (§4.4), the
claim hands out the lowest free machine ID (§4.2), and a fresh generator starts
at sequence 0 in the current window. So a process that claims within the same
1024 ms window in which another released, and issues before that window ends,
repeats the earlier holder's IDs exactly: same window, same machine ID,
sequence counting up from 0 again. No two holders were ever live at once, so
invariant S holds; invariant H does not. (Found by a consumer's local seeder;
reproduced against Postgres 17 with the v0.3.0 release statement: five of five
IDs repeated, 27 ms after the first holder started.)

**The mechanism.** The releaser records how far it issued, and the successor
starts above that:

1. **Release writes a floor** into `issued_through_ms` (§4.4): the end of the
   highest window in which the lease *confirmed* an ID (§6.6, confirmation),
   raised monotonically with `GREATEST`. Every ID is confirmed against its claim
   before it is used — `PgIdGenerator` does this internally, and a bare lease's
   contract requires it — so the lease sees every ID that leaves it and the
   floor is exact, with no estimate and nothing for the caller to hand over.
   Each claim starts its high-water mark at its seed (step 2), so a holder that
   confirmed nothing releases the seed, which `GREATEST` cannot use to lower
   the floor. An ID that was stamped but failed confirmation was never used,
   so leaving it out of the floor is safe even though the generator's state
   moved past it. The only release that carries no floor (`NULL`) is the one a
   `build()` performs after failing the skew check (§6.6).
2. **Claim returns the floor** (§4.2), and the new holder seeds its generator
   with `issued_through(seed)`, where `seed = max(row floor, db_now_ms − T −
   1024)`: the row's floor, raised to a floor derived from the database clock
   at the claim (`T` is `max_clock_skew`, §6.6). The database-derived part
   protects the *crash* path: it bounds the new holder's stamps from below by
   the shared clock, whatever its own clock does after the claim (§6.4,
   invariant 4). It sits one window below the earliest reading a verified
   holder's clock can show, so a holder within tolerance never waits for it.
3. **The generator waits out the seed** using the existing sequence-exhaustion
   rule (SPEC §5.4): with the seed's window marked exhausted, the first ID
   waits until the wall clock enters the next window. `generate()` sleeps,
   `generate_async()` awaits, and `try_generate()` returns
   `SequenceExhausted { retry_after }`. No new generator rule is involved, and
   the seed never makes the successor stamp an ID ahead of its own clock.
   `PgIdGenerator` sleeps at most one window per step and re-checks freshness
   between steps, so a clock stepped back after the claim cannot park a thread
   in one long sleep. Its blocking `generate()` can now block for up to the
   bound below on the first ID after a handoff, not only on sequence
   exhaustion; async callers should use `generate_async()`.

**Claims are published as a unit.** A claim is the tuple (machine ID, fencing
token, seed, generator, claim number, wall-clock self-poison deadline,
confirmed high-water mark), where the claim number comes from a process-wide
counter that increments on every claim, so it also tells one lease's claims
from another's and `confirm` rejects a claim taken from a different lease. It
cannot be keyed on the fencing token, which two claims can in principle share
(§5), nor on the machine ID, which a re-claim can repeat. The lease publishes
each claim as one object (immutable machine ID, token, seed and number; the
claim's one generator, built with its machine ID and the lease's epoch and
seeded at or above the seed when the claim is created; the deadline, which
verified heartbeats extend, and the high-water mark are atomics inside it), so
no reader can pair a new machine ID with an old seed, and every handle to a
claim issues from the same generator. Readers check
only the claim number on the hot path:

- **`PgIdGenerator`** follows the lease's current claim, switching whenever
  the claim number changes, issues from that claim's generator, and confirms
  each ID against that claim. Following by claim number matters: a holder
  whose lease was stolen, and which re-claims the *same* machine ID after the
  thief released it gracefully, would otherwise stay on the superseded claim,
  every ID of which fails confirmation (condition 1, §6.6), and stop issuing
  for good. When the lease creates a claim with the same machine ID as the
  previous one, the new claim's generator is also seeded at or above the
  previous generator's `issued_through()` as read at that moment, so it does
  not re-stamp windows the previous generator is known to have stamped. An ID
  the previous generator stamps after that read fails confirmation and is
  never used; safety rests on the stored floor and the claim's seed. The
  raised value seeds only the generator: the claim's seed, which confirmation
  and the high-water mark use, stays as step 2 computes it, because the
  previous generator may have stamped windows that failed confirmation.
- **A bare lease** exposes the claim as `claim() -> LeaseClaim` (and the
  bare counter as `claim_number()`, for the hot-path check). Its contract:
  issue from the current claim's generator, take the claim again whenever the
  claim number changes, and pass every ID through `confirm(&claim, id)` with
  the claim whose generator stamped it. It should also skip generation while
  `is_poisoned()`, as `PgIdGenerator` does. An ID stamped then cannot be
  confirmed, and if the host clock jumped forward past the lease's deadline,
  the stamp moves the claim's shared generator into that future window, where
  the hold rule (SPEC §5.3) keeps it once the clock is corrected: every ID
  from the claim then fails confirmation (condition 3, §6.6) until the
  claim's self-poison deadline reaches the end of that window, which after a
  large jump is in effect the rest of the claim's life. That fails closed.

**How long the successor waits.** Usually not at all. With agreeing clocks it
waits at most the rest of one window, and only when it claims straight after a
release. In the worst case, with both hosts within `max_clock_skew` (T) of the
database (§6.6), an unparked floor is at most T ahead of the database clock at
release and the successor's clock at most T behind it: about 2T plus one window
(≈ 11 s). A parked floor (§6.6) keeps the row unclaimable until the database
clock reaches it, so it costs at most about T plus one window (≈ 6 s). Network
latency between the release and the claim only shortens these.

**Scope.** The release floor covers only graceful releases; a holder that dies
writes none, and the deadline gap plus the database-derived seed protect its
successor instead (§6.3, §6.4). Writing a floor at every heartbeat would not
replace them: the holder keeps issuing after each heartbeat, so such a floor
always understates what it issued.

The lease is built with the ID space's epoch (`PgMachineIdLeaseBuilder::epoch`,
default `Epoch::DEFAULT`; `PgIdGenerator` passes its own), because confirmation
converts an ID's timestamp window to Unix milliseconds.

**Core API (`snowdrop-id`).** Two small additions, both in Unix milliseconds so
the value is independent of the generator's epoch:

- `IdGeneratorBuilder::issued_through(unix_ms: u64)` — IDs may already exist in
  every window up to and including the one containing `unix_ms`; the generator
  issues only in later windows. An instant before the epoch marks window 0 as
  used (matching how `try_generate` clamps a pre-epoch clock to window 0); one
  past the last representable window clamps to it, so the generator reports
  `EpochExhausted` once the clock gets there. The lease maps a negative column
  value to "no floor".
- `IdGenerator::issued_through(&self) -> Option<u64>` — the last millisecond of
  the latest window this generator has issued in or was seeded with; `None` if
  neither.

Seeding stores the state `(window, 2²² − 1)`, which the SPEC §5.2 algorithm
can reach by itself, so this needs no new state and no SPEC change: SPEC §5.3
already permits a deployment to "persist `last_ts` across restarts and apply
the hold rule to the persisted value", and treating the persisted window as
*exhausted* is the conservative reading — it never reuses a sequence value and
never stamps ahead of the clock. A static-machine-ID deployment can use the
same pair to persist its own high-water mark across restarts.

### 6.6 The clock-skew guard

**Why.** Both protections of invariant H compare timestamps issued on
*different hosts*: the deadline gap (§6.3) assumes their clocks roughly agree,
and the floor (§6.5) is an instant from one host's clock that another host
waits out on its own. A host clock that is badly wrong breaks both:

- **Fast** — the host issues IDs stamped in the future and writes a far-future
  floor. A clock a year ahead would make every successor of that machine ID
  wait a year, and since claims take the lowest free row, every process that
  boots afterwards would claim it and stall.
- **Slow** — the host issues IDs in windows that earlier holders of its machine
  ID may already have used: the SPEC §5.3 restart hazard, across hosts.

SPEC §5.3 already says deployments SHOULD wait for clock synchronization before
serving. The guard enforces that against the one clock every holder shares:
the database's.

**The sample.** The worker reads its wall clock just before (`t0`) and just
after (`t1`) running a claim or heartbeat statement, which returns the database
clock `d` (via `clock_timestamp()`, §4.2). The bracket is taken around the
statement itself, after the connection is acquired and the transaction begun,
so a slow pool does not widen it. The host's true reading at the instant `d`
was taken lies somewhere in `[t0, t1]`, so the sample has three outcomes, with
`T` = **`max_clock_skew` = 5 s**:

- **Verified** — `t1 − T ≤ d ≤ t0 + T`: every possible host reading is within T
  of `d`, so the offset is *proven* to be at most T. Latency can only make this
  harder to reach, never easier.
- **Skewed** — `d < t0 − T` or `d > t1 + T`: the offset exceeds T whatever the
  latency was.
- **Inconclusive** — anything else: the round trip was too slow to decide
  (possible only when `t1 − t0` exceeds `T − |offset|`, so a healthy host sees
  it only on a round trip of several seconds).

Errors report the midpoint estimate `(t0 + t1) / 2 − d`, signed as host minus
database (positive: host ahead), along with the round-trip time `t1 − t0`, so a
latency-driven failure is recognizable as such. The guard cannot tell *which*
clock is wrong, only that they disagree.

**Deadlines are anchored at `t0`.** The worker captures `t0` on both clocks —
a monotonic `Instant` and a wall reading — and on a verified claim or
heartbeat the local self-poison deadlines (monotonic and wall) count from that
`t0`, not from when the statement returns, and the database writes `reclaimable_after` from
`clock_timestamp()`, which is later than `t0` on the shared timeline. So the
time between the database writing a deadline and the worker recording its own
(the commit round trip, or a pause before it) only makes the worker poison
earlier, never later.

**Where it runs, and what each outcome does:**

| Sample | Verified | Skewed | Inconclusive |
|---|---|---|---|
| Claim in `build()` | After `COMMIT` succeeds, record the local expiry (bootloop self-poison, anchored at the claim's `t0`) and proceed. | Release the row at once — awaited, and the claim's only release, since no lease object exists yet to release it again on `Drop` — writing no floor (§4.4); return `PgLeaseError::ClockSkew`. Failing fast surfaces the fault at deploy time. | Re-sample with a bracketed `SELECT clock_timestamp()`, up to 3 times; if never verified, treat as skewed. A re-sample only verifies the clock: the expiry is still anchored at the *claim's* `t0` and the seed still uses the claim's `db_now_ms`, because invariant 4 measures from the claim's write. |
| Background re-claim after a lost lease | After `COMMIT` succeeds, record the local expiry (bootloop self-poison, anchored at the claim's `t0`); clear the poison. | Keep the row; poison generation with `PgGenerateError::ClockSkew`; the first heartbeat (20 s) re-checks. | As skewed: a fresh claim must be verified before it issues. |
| Heartbeat | After `COMMIT` succeeds, record the new local expiry (anchored at `t0`); clear any skew poison. | Keep the row (the database renewed it) but record **no** local expiry; poison generation with `PgGenerateError::ClockSkew`; re-check after the 30 s backoff. | Treat like a transient heartbeat error: record no local expiry, leave the skew state as it was, re-check after the 30 s backoff. |

Never recording an expiry from an unverified sample is what keeps a wrong
clock out of the deadlines: a clock that jumped a year ahead cannot push the
wall-clock deadline a year out, so it cannot stretch how long the lease stays
fresh or how far ahead a floor can reach. `is_poisoned()` reports `true` while
skew-poisoned. `ClockSkew` is a distinct error, not `MachineIdLeaseLost`,
because the lease is still held and the remedy is different: fix the clock,
not wait for a re-claim.

**Confirmation.** A freshness check *before* stamping cannot protect an ID by
itself: the thread can pause between the check and the stamp, and resume after
the lease aged out, or after it was stolen and re-claimed under a different
claim whose own freshness would pass a second check. So every ID is confirmed
*after* it is stamped, against the claim whose generator stamped it —
`confirm(&claim, id)`, which `PgIdGenerator` calls internally and a bare
lease's contract requires (§6.5). Confirmation passes only if:

1. the claim is still the lease's current claim (same claim number);
2. the lease is fresh: not lost, not skew-poisoned, and not aged past its
   self-poison deadline on either clock (§6.3);
3. the ID's own timestamp window **ends at or before that claim's wall-clock
   self-poison deadline**, converting the window to Unix milliseconds with the
   lease's epoch; and
4. the ID carries the claim's machine ID, and its window lies **after the
   claim's seed**.

Condition 4 is cheap insurance for bare leases: the claim's own generator
passes it, and it rejects a generator built by hand without the seed, or for
the wrong machine ID, which would otherwise pass 1–3 and repeat a
predecessor's IDs. (A generator built with a different epoch from the lease's
fails condition 3 or 4, or at worst overstates the floor, unless the epochs
differ by only seconds; `LeaseClaim` hands out its one generator, already
built, so the epoch cannot be changed by accident.)
Because condition 3 rejects the window *containing* the deadline, generation
effectively stops up to one window before the deadline; that is fail-closed.

On success it raises the claim's high-water mark to the end of the ID's window
(the release floor, §6.5); on failure the ID is discarded, and `PgIdGenerator`
retries once on a new claim if the claim changed. If a re-claim lands between
the checks and the raise, the mark goes onto the superseded claim, which is
never released; that is safe, because the ID's window still ends by the old
claim's deadline, which the successor's seed exceeds (invariant 4), so no lock
is needed. Condition 3 judges the ID by
its *value*, not by when it was stamped or what the clock says now, so neither
a pause nor a wall-clock step between stamp and confirmation can let a value
past the deadline through. Values are what invariants S and H are about, and
this removes in-flight generation from the timing budget (§6.1, §6.4).

**Why 5 s.** A healthy host disciplined by NTP sits within milliseconds of true
time (cloud time services typically quote error bounds well under a
millisecond), so 5 s leaves orders of magnitude of headroom, and a 5 s
disagreement between an application host and its database means something is
seriously wrong. Invariant 4 (§6.4) confirms 5 s is also tight enough for the
thinnest deadline gap.

**What the guard does not cover.** Samples are points in time: a host whose
clock steps between samples is caught at the next one (and a forward step
larger than the remaining freshness poisons at once, §6.3). A host whose every
sample comes back inconclusive (a round trip of several seconds, every time)
keeps renewing its row while staying poisoned locally and never re-claims; that
fails closed and is listed in §7. The database-derived
seed (§6.5) makes a successor's own steps after its claim harmless on the crash
path, and the release floor does the same on the graceful path, so what remains
is a holder's clock stepping forward between samples and issuing
future-stamped IDs before it is caught. That costs at most a parked row (next
paragraph), never a duplicate.

**Accepted consequence: a database clock fault stops the fleet.** If the
database's clock drifts more than 5 s from correctly synchronized hosts, every
new claim fails and every running generator poisons at its next heartbeat. ID
generation stops until the clock is fixed. This is deliberate: it fails closed,
consistent with self-poison everywhere else, and a fault of that size should
not go unnoticed.

**Release parking.** A forward clock step smaller than the lease's remaining
freshness — up to `self_poison_after` — lets the holder issue future-stamped
IDs until its next heartbeat notices. If it releases first, its floor lands
ahead of the database clock. The release statement (§4.4) therefore parks any
floor more than T ahead: the row stays unclaimable until the database clock
reaches it, so no successor inherits the wait. (A floor less than T ahead is
inherited, at a cost of at most about 2T plus one window, §6.5.) Parking costs
one machine ID, held for at most about `self_poison_after` (25 min) plus T:
the floor is the highest confirmed window, confirmation rejects any window
ending after the self-poison deadline, and that deadline is only ever set from
a verified sample.
Parking is the holder declaring its own deadline, the same principle as §3.1.

### 6.7 The durability assumption

Everything above treats the lease table as the one record of who holds what. A
holder acts on a claim or a heartbeat only once its `COMMIT` is acknowledged
(§4.2, §4.3), and from then on assumes the row says what it wrote. So the
database must **never lose a commit it has acknowledged**. If it does, coming
back or failing over in a state from before that commit, holders act on rows
that do not record them:

- **A lost claim.** The row shows the machine ID free, or still under its
  previous claim, while the holder issues under it. Another process can claim
  it at once, or a previous holder still running under that earlier claim
  renews it at its next heartbeat and issues again. Either way two live
  holders share a machine ID: invariant S is broken, and H with it. The
  holder finds out at its first heartbeat after the loss, when the fencing
  check fails: 20 s after its claim if it had not heartbeated yet, otherwise
  at most `heartbeat_interval` after its last acknowledged heartbeat. If it
  cannot reach the database it stops at its self-poison deadline instead.
- **A lost heartbeat.** The row keeps an earlier deadline than the one the
  holder counts from. After a lost *first* heartbeat the row is claimable 60 s
  after the claim (the bootloop grace) while the holder counts on the full
  TTL, so a claimer can overlap it until its next heartbeat, 10 min later.
  After one lost later heartbeat the row normally still has about 20 min (the
  TTL less one `heartbeat_interval`), and the next heartbeat to land repairs
  it; the two overlap only if every heartbeat until then fails, and then for
  at most the 5 min by which the holder's own deadline outlasts the row's. If
  the loss drops several heartbeats, the row keeps the deadline of the last
  one that survived, which may already have passed, and a claimer can overlap
  the holder until its next heartbeat.
- **A lost release** does no harm by itself: the row stays held to its
  deadline, as when a release never lands (§4.4). A claim made after that
  release is lost along with it, which is the first case. But if the
  heartbeats before the release are lost too, the row may be claimable at
  once with no floor to keep the next holder above the releaser's windows,
  which breaks H without two holders ever being live together.

Nothing in the design catches this in time, because self-poison, fencing and
the handoff floor all take the row at its word. (Reproduced against Postgres
17 with an asynchronous streaming standby and default settings: the standby
stopped receiving WAL, a holder claimed machine ID 0 on the primary, the
primary was killed and the standby promoted. A second process then claimed
machine ID 0 from the new primary, neither holder was poisoned, and five of
five IDs repeated.)

**What meets the assumption.**

- A single Postgres node with its default durability settings (`fsync = on`,
  `synchronous_commit = on`), on storage that honors flushes: crash recovery
  keeps every acknowledged commit.
- A failover only to a node that has every acknowledged commit. Synchronous
  replication provides one when `synchronous_standby_names` is set and
  `synchronous_commit` is `on` or `remote_apply` for the sessions the lease
  uses: a standby whose confirmation the commits waited for (with `FIRST`, a
  current synchronous standby; with `ANY`, the most advanced of the quorum).
  A standby outside that set does not qualify, nor does any standby once
  replication has fallen back to asynchronous. A single writer on storage
  that is itself replicated synchronously also qualifies.

**What does not.**

- Promoting an **asynchronous** standby after the primary fails. The primary
  acknowledges a commit without waiting for any standby, so the last commits
  can be missing however small the replication lag. (A planned switchover
  that shuts the primary down cleanly and lets the standby catch up loses
  nothing.)
- `synchronous_commit = off` for the sessions the lease uses, which
  acknowledges a commit before it is durable; or `local` under synchronous
  replication, which acknowledges it without waiting for a standby.
  `remote_write` holds unless the standby's operating system crashes too.
- Restoring the database from a backup, or rewinding it to an earlier point in
  time, while holders are running.

**After a loss.** If a failover or a restore may have dropped commits, stop
every process that uses the table, and start none (autoscaled replicas
included) until 30 min, the `reclaim_ttl`, after the last one stopped. IDs
issued between the loss and the stop may already repeat; the wait is what
keeps later ones from doing so. Stopping discards what each holder believed.
The wait is needed because a lost claim or a lost floor leaves nothing but
time to keep a new holder above the old ones: a holder's IDs can lie in
windows up to its self-poison deadline, at most `self_poison_after` plus
`max_clock_skew` past its last heartbeat (§6.6), and the database-derived
seed of a claim made 30 min after the stop is above that (§6.5).

If no holder's clock ran more than `max_clock_skew` ahead of the database in
the 25 min before it stopped, its IDs end at the stop rather than at its
deadline, and 15 s is enough: the gap of invariant 4 (§6.4), `2 ×
max_clock_skew` plus one window (about 11 s), then separates them. Either
figure assumes the new primary's clock agrees with the old one's, as NTP on
both provides (§6.3), since the new primary's clock becomes the shared
reference.

---

## 7. Failure analysis

| Scenario | Outcome |
|---|---|
| **GC / STW pause** past the deadline | Monotonic clock advances through the pause → worker self-poisons on resume; meanwhile its machine ID may have been stolen (correctly). No collision. |
| **VM suspend** past the deadline | Monotonic clock frozen, but wall-clock check (§6.3) trips → self-poison on resume. No collision. |
| **Network partition to DB** | Heartbeats fail; deadline not pushed; worker self-poisons at `self_poison_after`, before the row is stealable at `reclaim_ttl`. On reconnect it re-claims. |
| **Transient DB blip** (< heartbeat slack) | Deadline still in the future; worker keeps generating; next heartbeat repushes. No poison, no special-casing. |
| **Crash before first heartbeat** | `reclaimable_after` = claim + bootloop grace → the machine ID is freed in ~60 s. |
| **Primary failover**, no acknowledged commit lost | Lease row replicated; heartbeats resume against the new primary through the pool. No dedicated connection to lose. |
| **Failover or restore that loses acknowledged commits** (asynchronous standby promoted, `synchronous_commit = off`, backup restored) | Outside what the design defends (§6.7). A holder whose claim or heartbeat was lost can share its machine ID with a new claimer until its next heartbeat or its self-poison deadline, and duplicate IDs are possible. Stop every process that uses the table and start none for 30 min (15 s if no holder's clock ran ahead; §6.7). |
| **Lease stolen while holder alive** | Holder's next heartbeat sees fencing mismatch (0 rows) → poisons and re-claims. Between steal and detection it is *not* generating, because it already self-poisoned at `self_poison_after` (which precedes the steal). |
| **DB clock forward jump** | A jump past the deadlines frees live leases early. A jump of more than `max_clock_skew` also fails every correctly synchronized claimer's skew check, so a thief cannot issue under a stolen row, and holders poison at their next heartbeat: the fleet stops issuing rather than colliding (§6.6). A smaller jump is absorbed by the deadline margins (§6.4). NTP on the DB node is still assumed (§6.3). |
| **All machine IDs held** | Claim returns 0 rows → `NoMachineIdAvailable`. |
| **Graceful release, successor claims within the same window** | The successor inherits the floor and its generator waits for the next window before its first ID (§6.5). No collision. |
| **Release does not land** (runtime shuts down first) | The row is held to its deadline; the deadline gap separates the successor (§6.3). No collision. |
| **Claim-and-release without issuing** | The release carries at most the seed's floor; `GREATEST` never lowers the predecessor's (§4.4). No collision. |
| **Host clock more than 5 s off at boot** | `build()` fails with `PgLeaseError::ClockSkew` and releases the row, floor intact (§6.6). |
| **Host clock drifts or steps more than 5 s during a lease** | The next heartbeat poisons generation with `ClockSkew` (recording no expiry from the bad clock) until the clock is back in range; a forward step larger than the remaining freshness poisons at once via the wall-clock check (§6.3). A floor released in between is parked if it is more than 5 s ahead of the database, and otherwise inherited at a cost of a wait of at most about 11 s (§6.5, §6.6). |
| **Successor's clock steps back after its claim** | Its seed bounds it from below on both paths (release floor, database-derived floor), so it waits rather than stamping old windows; `PgIdGenerator` re-checks freshness at least every window while waiting (§6.5). |
| **Thread paused between freshness check and stamp** (or the lease is stolen and re-claimed meanwhile) | Confirmation rejects the ID: its claim is no longer current, or its window ends after that claim's deadline (§6.6). `PgIdGenerator` retries once on the new claim. No collision. |
| **Every skew sample inconclusive** (round trips of several seconds, every time) | The holder keeps renewing its row but stays poisoned and never re-claims. Fails closed; ID generation on that host stops until latency recovers (§6.6). |
| **DB clock more than 5 s off** | Every claim fails and every generator poisons at its next heartbeat; ID generation stops until the clock is fixed. Deliberately fail-closed (§6.6). |

---

## 8. Deliberately dropped

- **`reclaim_token`.** Its only real benefit (reclaiming a machine ID before the
  timeout, e.g. to bound a crash-looper to one machine ID) requires bypassing the
  freshness check — which is exactly the "steal from a live worker" footgun.
  The useful version *is* the dangerous version. Boot-loop exhaustion is already
  bounded by the fast first heartbeat + 60 s grace. Additive to re-add later if
  a real user needs it. (YAGNI.)
- **`LeaseLossPolicy` (Poison/Optimistic).** In the age-based model, `Optimistic`
  is precisely "generate past lease expiry" — the collision footgun. There is
  now one behavior: always self-poison at the derived threshold.
- **The dedicated `PgConnection`.** Replaced by the caller's `PgPool` (§2).
- **`machine_ids(range)` partitioning, the advisory-lock `namespace`, and
  configurable table names.** Independent ID spaces are expressed by a different
  **schema** (`schema_name`); a single knob replaces all of these, and keeping
  the table name fixed lets future versions add tables to the schema without
  breaking configuration.
- **A release quarantine** (release writes `reclaimable_after = NOW() + Q`
  instead of `NULL`). The first fix considered for the handoff hazard (§6.5):
  one line of SQL, no new column. Rejected for the floor because it is only
  probabilistic — it holds only while the two hosts' clocks disagree by less
  than `Q` minus one window, and past that it **fails unsafe** (silent
  duplicates), where the floor fails safe (a wait). It would also park every
  released machine ID, pushing quick restarts onto higher machine IDs and
  longer base62 strings, where the floor leaves the ID reusable at once.
- **A claim-side wait without a stored floor** (a fresh generator waits out the
  window of its claim). Rejected: it charges every boot, cannot account for the
  releaser's clock, and protects only `PgIdGenerator`, not bare leases.

---

## 9. API sketch

```rust
use snowdrop_id_postgres::{PgIdGenerator, PgMachineIdLease};
use snowdrop_id::Epoch;

// Provision once (migration) — or skip and use .auto_provision(true) below.
sqlx::raw_sql(PgMachineIdLease::schema_sql()).execute(&pool).await?;   // &'static str
sqlx::raw_sql(PgMachineIdLease::seeding_sql()).execute(&pool).await?;

let generator = PgIdGenerator::builder(pool)          // caller-provided PgPool
    .schema_name("public")?                           // default; quoted, isolated ID space
    .auto_provision(false)                            // default: nothing is created
    .epoch(Epoch::DEFAULT)
    .build()                                           // claims a machine ID (skew-checked, §6.6),
    .await?;                                           // seeds from its floor (§6.5), spawns heartbeat task

let id = generator.generate()?;      // self-poisons if the lease is not provably fresh
generator.machine_id();              // current leased machine ID (may change after a steal + re-claim)
generator.is_poisoned();             // observability
// Drop → best-effort fenced release, carrying the highest confirmed window as
//        the handoff floor
```

A bare lease, for callers that issue IDs from its claims themselves (§6.5):

```rust
let lease = PgMachineIdLease::builder(pool).build().await?;

// For each ID: take the current claim, issue from its generator, then confirm
// against that claim before use.
let claim = lease.claim();                           // LeaseClaim: a handle to the current claim
let id = lease.confirm(&claim, claim.generator().generate()?)?;   // Err: discard and retry

drop(lease);   // releases with the highest confirmed window as the floor
```

`PgMachineIdLeaseBuilder::epoch(Epoch)` sets the ID space's epoch (default
`Epoch::DEFAULT`), which confirmation needs. `LeaseClaim` (a cheap handle to
one claim: immutable identity, its generator, live deadline and high-water
mark): `machine_id()`, `number() -> u64` (process-wide claim counter),
`issued_through() -> Option<u64>` (the seed), `generator() -> &IdGenerator`
(the claim's one generator, with machine ID and epoch applied and seeded at or
above the claim's seed, shared by
every handle to the claim). `PgMachineIdLease::confirm(&LeaseClaim, Id) -> Result<Id,
PgGenerateError>`: `ClockSkew` if skew-poisoned, otherwise
`MachineIdLeaseLost` for any failed condition (§6.6).

`PgLeaseError`: `Database` | `NoMachineIdAvailable` | `TableNotSeeded` |
`InvalidSchemaName` | `ClockSkew { offset_ms, rtt_ms }` (§6.6).
`PgGenerateError`: `EpochExhausted` (permanent) | `MachineIdLeaseLost`
(poisoned; retry after re-claim) | `ClockSkew { offset_ms, rtt_ms }` (lease
held, clock out of tolerance; resumes once a sample is verified). `offset_ms`
is the midpoint estimate, host minus database (positive: host ahead); `rtt_ms`
is the bracket width.

Core additions in `snowdrop-id` (§6.5):

```rust
let generator = IdGenerator::builder(machine_id)
    .issued_through(floor_unix_ms)   // windows up to and including this instant's are taken
    .build();
generator.issued_through();          // Option<u64>: end of the latest window issued or seeded
```

---

## 10. Future work

The crate ships with **all timings fixed** and no `reclaim_token`. The intent is to
learn from real-world use before committing to a configuration surface — an
unused knob is just another footgun. Likely candidates, once there is evidence
for them:

- **Tunable timings.** Promote the §6.2 constants (including `max_clock_skew`)
  to railed builder methods (§6.4), with a `max_ttl` cap to bound how long a
  dead worker can squat a machine ID.
- **Scale-to-zero / intermittent-traffic databases.** A service with low,
  bursty traffic backed by a scale-to-zero Postgres may want a very long
  heartbeat interval — on the order of a day — so heartbeats do not keep the
  database perpetually awake and billed. That pulls several decisions with it:
  `reclaim_ttl` must grow to match (so a day-long heartbeat still tolerates a
  missed beat), which lengthens the worst-case reclaim latency, which is exactly
  the case where reclaiming a *specific* prior machine ID quickly becomes valuable
  again — see `footgun_reclaim_token` below.
- **`footgun_reclaim_token`.** A power-user opt-in to reclaim a specific machine
  ID by a caller-supplied token (e.g. a StatefulSet ordinal) *before* its
  deadline, trading the freshness guarantee for fast, stable reclaim. Dropped (§8) because its useful form bypasses freshness; worth revisiting
  for the long-heartbeat case above, where the deadline may be a day away and
  waiting it out is untenable. Would ship named to advertise the sharp edge, and
  documented as requiring a token that is unique among concurrently live workers.
- **Metrics hooks.** A callback exposing heartbeat success/failure and poison
  transitions, if `is_poisoned()` proves insufficient for operators.

Whatever we add here must preserve invariant S (§1) by default; configuration
should widen operational fit, not open a path to duplicate IDs without an
explicit, loudly-named opt-in.

---

## 11. Extending to other backends

The lease *protocol* above — holder-declared `reclaimable_after`, a fencing
token, client self-poison, lowest-free claim, the monotonic handoff floor, and a
skew check against the backend's clock — is backend-agnostic. A backend
needs a clock every holder can read to serve as the shared reference (§6.6),
and must not lose a write it has acknowledged (§6.7). This document is its
portable spec; a Redis, DynamoDB, or MySQL backend would
implement the same protocol with very different mechanics (Redis: `SET NX PX` +
Lua; Dynamo: conditional writes; MySQL: `SKIP LOCKED` but no `UPDATE …
RETURNING`).

When that day comes, each backend should be its **own sibling crate**
(`snowdrop-id-redis`, …) depending on `snowdrop-id` — **not** a feature flag in
one crate. Redis, Dynamo, and sqlx are heavy, mutually-exclusive dependency
trees, and cargo features are additive (you can't express "exactly one
backend"), so a single multi-backend crate would be a dependency and maintenance
mess. The backend-agnostic pieces (the `LeaseShared` self-poison state machine,
the timing constants, the handoff floor and skew-guard logic,
`PgGenerateError::MachineIdLeaseLost` and `ClockSkew`) are worth lifting
into a shared crate — but only once a **second** backend exists to reveal the
right abstraction (rule of three); until then, duplicating them once is cheaper
than guessing.
