# Design: Postgres machine-ID leasing (`PgIdGenerator`)

**Status:** Implemented in v0.2.0; relocated to its own crate in v0.3.0;
handoff floor and clock-skew guard (§6.5–§6.6) designed for v0.4.0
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
show up under a pooler or a failover.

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
dies is separated from its successor by the deadline gap (§6.3), and a holder
that releases gracefully hands its successor an explicit floor (§6.5).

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
survives failover (the lease is just a row, replicated like all data). It also
lets the generator use the caller's ordinary `PgPool` instead of owning a
dedicated connection — the single biggest deployability win here.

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

Durations are bound as **integer seconds** (`NOW() + $n * INTERVAL '1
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
  pre-v0.4.0 table lacks, so an upgraded fleet needs no manual migration.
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
    SET claimed_at        = NOW(),
        reclaimable_after = NOW() + $1 * INTERVAL '1 second'   -- $1 = bootloop grace (~60s)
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
- **`issued_through_ms`** is the row's handoff floor; the new holder's
  generator starts above it (§6.5).
- **`db_now_ms`** samples the database clock for the skew guard (§6.6). It uses
  `clock_timestamp()`, the time the statement actually runs, rather than
  `NOW()`, the transaction's start time, so the sample sits inside the round
  trip the worker brackets with its own clock.
- **A claim that fails the skew check** (§6.6) is not kept. When `build()` is
  claiming, it releases the row at once (§4.4, carrying no floor of its own)
  and returns `PgLeaseError::ClockSkew`. A background re-claim after a lost
  lease keeps the row but poisons generation, exactly like a heartbeat that
  fails the check (§4.3).

### 4.3 Heartbeat

Pushes the deadline out to the full TTL, **fenced** on `claimed_at` so a zombie
whose lease was already stolen cannot resurrect it.

```sql
UPDATE "public"."snowdrop_machine_id_leases"
SET reclaimable_after = NOW() + $1 * INTERVAL '1 second'   -- $1 = reclaim TTL (~1800s)
WHERE machine_id = $2
  AND to_char(claimed_at AT TIME ZONE 'UTC', 'YYYYMMDDHH24MISSMS')::bigint = $3
RETURNING (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint AS db_now_ms;  -- skew sample (§6.6)
```

**No row returned ⇒ the lease was stolen** (someone re-claimed the row, so
`claimed_at` and thus the fencing token changed). The worker poisons and
re-claims a fresh machine ID. A row returned ⇒ lease renewed; record a new local
expiry (§6), then run the skew check (§6.6) on `db_now_ms`:

- **Within tolerance:** clear any skew poison; next heartbeat after the full
  interval.
- **Out of tolerance:** the lease is still held (the row was renewed, and the
  local expiry is still recorded), but generation is poisoned with
  `PgGenerateError::ClockSkew` until a later heartbeat passes the check. The
  next heartbeat comes after the transient-error backoff (30 s) rather than the
  full interval, so generation resumes soon after the clock is corrected.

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
  `NULL`s, so a holder that issued nothing — including a `build()` that failed
  the skew check — passes `NULL` and leaves its predecessor's floor intact.
  Overwriting instead would let a quick claim-and-release erase the floor and
  reopen the duplicate. Every `SET` expression reads the row's *old* values, so
  both `GREATEST`s see the same pre-update floor.
- **Normally the row is claimable at once**, with the floor riding along. Only
  a floor more than the skew tolerance ahead of the database clock — evidence
  that this holder's clock ran fast (§6.6) — parks the row until the database
  clock reaches the floor, so no successor inherits a long wait.

Fencing matters here too: a zombie must not release a row another worker now
holds.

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
  milliseconds, and in principle two claims could share a token. That is
  harmless: the releaser aborted its heartbeat task before releasing, so no
  worker is left holding the old token to confuse with the new one. A worker's
  own heartbeats never touch `claimed_at`, so its token is stable for the
  lease's life.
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
self_poison_after  +  clock_skew_budget  +  generation_in_flight  <  reclaim_ttl
```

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
issuing when it self-poisons, and its row becomes claimable only at the
deadline, `poison_margin` later (5 min; 15 s for a fresh claim that never
heartbeated). A successor therefore issues at least that long after the dead
holder's last ID, so its timestamp windows are strictly later — provided the
two hosts' clocks disagree by less than the gap minus one window. The skew
guard (§6.6) enforces that bound, and §6.4 checks it against the thinnest gap.
A holder that releases gracefully opens no such gap, which is what §6.5 is for.

### 6.4 Invariants among the fixed timings

Because these ship as fixed constants, the relationships below are properties we
verify once with `const` assertions at compile time, not runtime validation:

1. `first_heartbeat_delay (20 s) < bootloop_grace (60 s)` — a healthy worker
   extends its deadline before the row is stealable.
2. `heartbeat_interval (10 min) ≤ self_poison_after / 2 (12.5 min)` — a single
   missed beat must not poison you.
3. `self_poison_after (25 min) < reclaim_ttl (30 min)` by `poison_margin`
   (5 min, comfortably above the ~60 s needed to cover skew + in-flight
   generation) — the core inequality of §6.1.
4. `2 × max_clock_skew (10 s) + one window (1.024 s) < bootloop_grace −
   bootloop_self_poison (15 s)` — even the thinnest deadline gap separates a
   dead holder's windows from its successor's, when both hosts pass the skew
   guard (§6.3, §6.6). Each host may be up to `max_clock_skew` from the
   database in opposite directions, hence the factor of two.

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

1. **Release writes a floor** into `issued_through_ms` (§4.4): an instant in or
   after the last window the releaser issued in, raised monotonically with
   `GREATEST`.
   - **`PgIdGenerator`** knows exactly. Its `Drop` hands the lease the inner
     generator's `issued_through()` (below) before the lease's own `Drop` runs
     the release. That value already reflects the hold rule, so a window held
     ahead of the wall clock (SPEC §5.3) is covered.
   - **A bare `PgMachineIdLease`** cannot see the caller's generator, so it
     writes the latest wall-clock reading its `is_poisoned()` checks observed
     (including one taken at release), capped at its wall-clock self-poison
     deadline. A caller that follows the lease's contract — check
     `is_poisoned()`, then generate — issues every ID at or before such a
     reading, and none after the deadline. This is an estimate, tight under that
     contract; `PgIdGenerator` is exact. Only `is_poisoned()` records readings —
     `PgIdGenerator`'s per-ID freshness check does not — so the exact path pays
     nothing on the hot path.
2. **Claim returns the floor** (§4.2), and the new holder's generator is built
   with `issued_through(floor)`: it treats every window up to and including the
   one containing the floor as fully issued.
3. **The generator waits out the floor** using the existing sequence-exhaustion
   rule (SPEC §5.4): with the floor's window marked exhausted, the first ID
   waits until the wall clock enters the next window. `generate()` sleeps,
   `generate_async()` awaits, and `try_generate()` returns
   `SequenceExhausted { retry_after }`. No new generator rule is involved, and
   the floor never makes the successor stamp an ID ahead of its own clock.

**Re-seed per claim, not per machine ID.** `PgIdGenerator` rebuilds its inner
generator, seeded with the new claim's floor, whenever the lease's claim
changes — not only when the machine ID changes. Otherwise a holder whose lease
was stolen, and which re-claims the *same* machine ID after the thief released
it gracefully, would keep its stale generator and never see the thief's floor.

**How long the successor waits.** Usually not at all. With agreeing clocks it
waits at most the rest of one window, and only when it claims straight after a
release. With both hosts within
`max_clock_skew` (T) of the database (§6.6), the worst case is 2T (10 s): an
unparked floor is at most T ahead of the database clock at release, and the
successor's clock is at most T behind it. A parked floor (§6.6) costs at most T,
because the row stays unclaimable until the database clock reaches it.

**Scope.** The floor covers only graceful releases; a holder that dies writes
none, and the deadline gap protects its successor instead (§6.3). Writing a
floor at every heartbeat would not replace the gap: the holder keeps issuing
after each heartbeat, so such a floor always understates what it issued.

**Core API (`snowdrop-id`).** Two small additions, both in Unix milliseconds so
the value is independent of the generator's epoch:

- `IdGeneratorBuilder::issued_through(unix_ms: u64)` — IDs may already exist in
  every window up to and including the one containing `unix_ms`; the generator
  issues only in later windows. An instant before the epoch has no effect; one
  past the last representable window clamps to it.
- `IdGenerator::issued_through(&self) -> Option<u64>` — the last millisecond of
  the latest window this generator has issued in or was seeded with; `None` if
  neither.

Both are expressions of SPEC §5.3, which already permits a deployment to
"persist `last_ts` across restarts and apply the hold rule to the persisted
value". Seeding the persisted window as *exhausted* is the conservative reading:
it never reuses a sequence value and never stamps ahead of the clock. No SPEC
change is needed. A static-machine-ID deployment can use the same pair to
persist its own high-water mark across restarts.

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

**The check.** The worker reads its wall clock just before (`t0`) and just
after (`t1`) running a claim or heartbeat statement, which returns the database
clock `d` (via `clock_timestamp()`, §4.2). The offset is `t0 − d` if
`d < t0` (host ahead), `d − t1` if `d > t1` (host behind), and zero otherwise.
The check fails when the offset exceeds **`max_clock_skew` = 5 s**. Network
and queueing delay only widen the bracket, which errs toward passing, so latency
alone can never trip the guard. The bracket is taken around the statement
itself, after the connection is acquired, so a slow pool does not loosen it.

**Where it runs, and what failing does:**

| Check | On failure |
|---|---|
| Claim in `build()` | Release the row at once, writing no floor of its own (§4.4), and return `PgLeaseError::ClockSkew`. Nothing has been handed to the caller, so failing fast is safe, and it surfaces the fault at deploy time. |
| Background re-claim after a lost lease | Keep the row and poison generation with `PgGenerateError::ClockSkew`; the next heartbeat re-checks. |
| Every heartbeat | Keep the row (it was renewed) and poison generation with `PgGenerateError::ClockSkew`; re-check after 30 s rather than the full interval. |

`is_poisoned()` reports `true` while skew-poisoned. `ClockSkew` is a distinct
error, not `MachineIdLeaseLost`, because the lease is still held and the remedy
is different: fix the clock, not wait for a re-claim. Both errors report the
measured offset, signed as host minus database. The guard cannot tell *which*
clock is wrong, only that they disagree.

**Why 5 s.** A healthy host disciplined by NTP sits within milliseconds of true
time (cloud time services typically quote error bounds well under a
millisecond), so 5 s leaves orders of magnitude of headroom, and a 5 s
disagreement between an application host and its database means something is
seriously wrong. Invariant 4 (§6.4) confirms 5 s is also tight enough to keep
the thinnest deadline gap safe.

**Accepted consequence: a database clock fault stops the fleet.** If the
database's clock drifts more than 5 s from correctly synchronized hosts, every
new claim fails and every running generator poisons at its next heartbeat. ID
generation stops until the clock is fixed. This is deliberate: it fails closed,
consistent with self-poison everywhere else, and a fault of that size should
not go unnoticed.

**Release parking.** One case slips between heartbeats. A forward clock jump
larger than the lease's remaining freshness trips the wall-clock self-poison at
once (§6.3), but a smaller one — up to `self_poison_after` — lets the holder
issue future-stamped IDs until its next heartbeat notices. If it releases
first, its floor lands well ahead of the database clock. The release statement
(§4.4) therefore parks any floor more than `max_clock_skew` ahead: the row
stays unclaimable until the database clock reaches it, so no successor
inherits the wait. The cost is one machine ID, held for at most about
`self_poison_after` (25 min): a `PgIdGenerator` issues nothing past its
self-poison deadline, and a bare lease's floor is explicitly capped at it
(§6.5), so neither floor can run further ahead than that deadline. Parking is
the holder declaring its own deadline, the same principle as §3.1.

---

## 7. Failure analysis

| Scenario | Outcome |
|---|---|
| **GC / STW pause** past the deadline | Monotonic clock advances through the pause → worker self-poisons on resume; meanwhile its machine ID may have been stolen (correctly). No collision. |
| **VM suspend** past the deadline | Monotonic clock frozen, but wall-clock check (§6.3) trips → self-poison on resume. No collision. |
| **Network partition to DB** | Heartbeats fail; deadline not pushed; worker self-poisons at `self_poison_after`, before the row is stealable at `reclaim_ttl`. On reconnect it re-claims. |
| **Transient DB blip** (< heartbeat slack) | Deadline still in the future; worker keeps generating; next heartbeat repushes. No poison, no special-casing. |
| **Crash before first heartbeat** | `reclaimable_after` = claim + bootloop grace → the machine ID is freed in ~60 s. |
| **Primary failover** | Lease row replicated; heartbeats resume against the new primary through the pool. No dedicated connection to lose. |
| **Lease stolen while holder alive** | Holder's next heartbeat sees fencing mismatch (0 rows) → poisons and re-claims. Between steal and detection it is *not* generating, because it already self-poisoned at `self_poison_after` (which precedes the steal). |
| **DB clock forward jump** | A jump past the deadlines frees live leases early. A jump of more than `max_clock_skew` also fails every correctly synchronized claimer's skew check, so a thief cannot issue under a stolen row, and holders poison at their next heartbeat: the fleet stops issuing rather than colliding (§6.6). A smaller jump is absorbed by the deadline margins (§6.4). NTP on the DB node is still assumed (§6.3). |
| **All machine IDs held** | Claim returns 0 rows → `NoMachineIdAvailable`. |
| **Graceful release, successor claims within the same window** | The successor inherits the floor and its generator waits for the next window before its first ID (§6.5). No collision. |
| **Release does not land** (runtime shuts down first) | The row is held to its deadline; the deadline gap separates the successor (§6.3). No collision. |
| **Claim-and-release without issuing** | The release passes no floor; `GREATEST` keeps the predecessor's (§4.4). No collision. |
| **Host clock more than 5 s off at boot** | `build()` fails with `PgLeaseError::ClockSkew` and releases the row, floor intact (§6.6). |
| **Host clock drifts or steps more than 5 s during a lease** | The next heartbeat poisons generation with `ClockSkew` until the clock is back in range; a large forward step poisons at once via the wall-clock check (§6.3). A floor written in between is parked, not inherited (§6.6). |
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
// Drop → best-effort fenced release, carrying the handoff floor
```

`PgLeaseError`: `Database` | `NoMachineIdAvailable` | `TableNotSeeded` |
`InvalidSchemaName` | `ClockSkew { offset_ms }` (host minus database; §6.6).
`PgGenerateError`: `EpochExhausted` (permanent) | `MachineIdLeaseLost`
(poisoned; retry after re-claim) | `ClockSkew { offset_ms }` (lease held, clock
out of tolerance; resumes once a heartbeat passes the check).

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
needs a clock every holder can read to serve as the shared reference (§6.6). This
document is its portable spec; a Redis, DynamoDB, or MySQL backend would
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
