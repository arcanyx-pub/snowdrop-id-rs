# snowdrop-id-postgres

[![crates.io](https://img.shields.io/crates/v/snowdrop-id-postgres.svg)](https://crates.io/crates/snowdrop-id-postgres)
[![docs.rs](https://img.shields.io/docsrs/snowdrop-id-postgres)](https://docs.rs/snowdrop-id-postgres)

Postgres-backed **machine-ID leasing** for [`snowdrop-id`](https://crates.io/crates/snowdrop-id).

A [Snowdrop ID](https://crates.io/crates/snowdrop-id) generator stamps a 10-bit
machine ID into every ID, and every concurrently active generator in an ID
space must use a distinct one. This crate leases those machine IDs from a small
Postgres table instead of assigning them statically: a worker claims the lowest
free machine ID, a background task heartbeats to hold the lease, and the machine
ID is released on drop (or reclaimed after its deadline if the process dies).

Every operation is a single pooled statement with no session state, so it works
through an ordinary `PgPool` under any PgBouncer pooling mode and survives a
primary failover that loses no acknowledged commit (see
[Durability](#durability)). A generator refuses to issue IDs while it cannot
prove its lease is still held, so no two live workers ever share a machine ID.

```rust
use snowdrop_id_postgres::{PgIdGenerator, PgMachineIdLease};
use sqlx::PgPool;

let pool = PgPool::connect("postgres://…").await?;

// The lease table (`public.snowdrop_machine_id_leases` by default) must exist
// first. Provision it in your migrations…
sqlx::raw_sql(PgMachineIdLease::schema_sql()).execute(&pool).await?;  // idempotent DDL
sqlx::raw_sql(PgMachineIdLease::seeding_sql()).execute(&pool).await?; // idempotent seed
// …or opt into automatic creation with `.builder(pool).auto_provision(true)`.

let generator = PgIdGenerator::new(pool).await?; // claims the lowest free machine ID
let id = generator.generate()?;
```

## Provisioning

Creating the table is **not** automatic by default — it needs DDL rights (and,
for a custom schema, `CREATE` on the database) that many production roles lack:

- **Out-of-the-box:** `auto_provision(true)` creates the schema, table, and seed
  rows on boot, race-safely across many instances starting at once.
- **Migrations:** run `schema_sql()` (DDL) then `seeding_sql()` (seed) once; both
  are idempotent. The role running `schema_sql()` must own the table, since it
  ends with an `ALTER TABLE`.
- **Declarative (e.g. Atlas):** feed `schema_sql()`'s output to your tool as the
  desired schema, and run `seeding_sql()` as a deploy step (such tools don't
  manage row data).

The lease lives in `public` by default; `schema_name("…")` puts it in a
dedicated (quoted) schema for an isolated ID space.

### Upgrading from 0.3

0.4 adds an `issued_through_ms` column. Re-run `schema_sql()` (it appends
`ALTER TABLE … ADD COLUMN IF NOT EXISTS`), or let `auto_provision(true)` add
it on boot; either way the `ALTER TABLE` needs the role to own the table.
0.3 and 0.4 holders must not share a lease table: 0.3 neither writes nor
honors the handoff floor. Stop every 0.3 holder, then wait about 15 seconds
before starting 0.4 holders, so none of them can repeat IDs a 0.3 holder
issued in its last windows.

## Handoffs and clocks

- **Handoff wait.** A released machine ID is normally claimable at once, and its
  release records the last timestamp window the holder issued in. The next
  holder issues only in later windows, so its first ID may wait for up to a
  window (longer only if the two hosts' clocks disagree: about 11 s at worst).
  `generate()` blocks for that wait; async callers should use
  `generate_async()`.
- **Clock agreement.** Each host's clock must agree with the database's within
  5 s. Claims and heartbeats check it: `build()` fails with
  `PgLeaseError::ClockSkew`, and a running generator returns
  `PgGenerateError::ClockSkew` until the clocks agree again.
- **Bare leases.** To issue IDs from a `PgMachineIdLease` yourself, issue from
  the current claim's generator and confirm every ID against that claim before
  using it: `let claim = lease.claim();`, then
  `lease.confirm(&claim, claim.generator().generate()?)?`. Every handle to a
  claim shares its one generator, so this is safe per request and across
  threads; take the claim again whenever `lease.claim_number()` changes, and
  skip generation while `lease.is_poisoned()`.

## Durability

The lease table is the only record of who holds which machine ID, so the
database must not lose a commit it has acknowledged:

- **Fine:** a single Postgres node with default settings; failover to a
  standby that has every acknowledged commit (a synchronous standby), or onto
  synchronously replicated storage.
- **Not fine:** promoting an asynchronous standby after the primary fails;
  `synchronous_commit = off` (or `local` under synchronous replication) for
  the lease's sessions; restoring from a backup while workers run. Each can
  drop a recent claim or heartbeat, after which two live workers can hold the
  same machine ID and issue duplicate IDs.

If commits may have been lost, stop every process that uses the table and
start none for 30 minutes. 15 seconds is enough if no worker's clock ran
ahead of the database. The
[design doc](https://github.com/arcanyx-pub/snowdrop-id-rs/blob/main/docs/pg-machine-id-leasing.md)
(§6.7) has the reasoning.

See
[`docs/pg-machine-id-leasing.md`](https://github.com/arcanyx-pub/snowdrop-id-rs/blob/main/docs/pg-machine-id-leasing.md)
for the full design.

## License

MIT
