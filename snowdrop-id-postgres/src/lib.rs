//! Postgres-backed machine-ID leasing for `snowdrop-id` generators.
//!
//! Machine IDs must be unique among concurrently active generators. This
//! crate leases them from a small Postgres table
//! (`public.snowdrop_machine_id_leases` by default): a worker claims the lowest
//! free machine ID, then a background task heartbeats to keep the lease alive.
//! Every operation is a single autocommit statement with no session state, so —
//! unlike session advisory locks — it works through a connection pool and under
//! any pgBouncer pooling mode, and survives a primary failover.
//!
//! Provisioning fits three workflows: `auto_provision(true)` creates, seeds and
//! upgrades the table on boot (needs DDL rights); or run
//! [`PgMachineIdLease::schema_sql`] and [`PgMachineIdLease::seeding_sql`] in
//! your own migrations. See `docs/pg-machine-id-leasing.md` for the full design
//! rationale. The safety-critical points:
//!
//! - **Liveness is holder-declared.** Each lease row stores `reclaimable_after`,
//!   a deadline the holder pushes forward on every heartbeat. A claimer steals a
//!   row only once `NOW()` passes that deadline, so no claimer applies its own
//!   timing policy to another worker's lease.
//! - **Self-poison, not just fencing.** A fencing token ([`claimed_at`]) lets a
//!   heartbeat detect that a lease was stolen, but generation never touches the
//!   database, so detection alone is too slow. The generator therefore refuses
//!   to generate ([`PgGenerateError::MachineIdLeaseLost`]) once it cannot prove
//!   its lease is fresh — measured against both a monotonic and a wall clock, so
//!   a VM suspend cannot mask an expired lease.
//! - **Handoffs never repeat IDs.** A release records the end of the last
//!   timestamp window the holder issued in (the *handoff floor*), and the next
//!   holder of that machine ID issues only in later windows. So the first ID
//!   after a handoff may wait for up to a window (more if the two hosts' clocks
//!   disagree); async callers should use [`PgIdGenerator::generate_async`].
//! - **Clocks must agree with the database.** Every claim and heartbeat checks
//!   this host's clock against the database's; a disagreement of more than 5 s
//!   fails [`build`](PgMachineIdLeaseBuilder::build) with
//!   [`PgLeaseError::ClockSkew`], or stops generation with
//!   [`PgGenerateError::ClockSkew`] until the clocks agree again.
//!
//! [`claimed_at`]: https://www.postgresql.org/docs/current/functions-datetime.html

#![warn(missing_docs)]
#![forbid(unsafe_code)]

use core::fmt;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::Poll;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use const_format::formatcp;
use sqlx::PgPool;
use tokio::sync::oneshot;

use snowdrop_id::{Epoch, Id, IdGenerator, MachineId, TryGenerateError};

/// Default schema for the lease table: `public` (the connection's default), so
/// a lease needs only create-table rights — not `CREATE` on the database for a
/// dedicated schema. Override with
/// [`schema_name`](PgMachineIdLeaseBuilder::schema_name).
pub const DEFAULT_SCHEMA: &str = "public";

/// Fixed, `snowdrop_`-prefixed lease table name (unqualified). The prefix keeps
/// it collision-safe in a shared schema like `public`.
const LEASES_TABLE: &str = "snowdrop_machine_id_leases";

/// The handoff-floor column (docs §3, §6.5): Unix milliseconds.
const FLOOR_COLUMN_NAME: &str = "issued_through_ms";
const FLOOR_COLUMN: &str = formatcp!("{} BIGINT", FLOOR_COLUMN_NAME);

/// The lease table's column definition, shared by every DDL flavor so the shape
/// is defined in one place.
const LEASES_COLUMNS: &str = formatcp!(
    "machine_id SMALLINT PRIMARY KEY, \
     claimed_at TIMESTAMPTZ, \
     reclaimable_after TIMESTAMPTZ, \
     {}",
    FLOOR_COLUMN
);

/// The quoted, qualified lease-table reference in the default `public` schema,
/// assembled at compile time so the migration DDL getters can be `&'static str`.
const QUALIFIED_DEFAULT: &str = formatcp!("\"{}\".\"{}\"", DEFAULT_SCHEMA, LEASES_TABLE);

/// Default-schema migration DDL, `&'static str` so callers can pass it to
/// `sqlx::raw_sql` without `AssertSqlSafe`. Matches `schema_ddl(DEFAULT_SCHEMA)`.
const SCHEMA_SQL: &str = formatcp!(
    "CREATE TABLE IF NOT EXISTS {} ({}) WITH (fillfactor = 70); \
     ALTER TABLE {} ADD COLUMN IF NOT EXISTS {};",
    QUALIFIED_DEFAULT,
    LEASES_COLUMNS,
    QUALIFIED_DEFAULT,
    FLOOR_COLUMN
);

/// Default-schema seed DML. Matches `seeding_ddl(DEFAULT_SCHEMA)`.
const SEEDING_SQL: &str = formatcp!(
    "INSERT INTO {} (machine_id) SELECT generate_series(0, 1023) \
     ON CONFLICT (machine_id) DO NOTHING;",
    QUALIFIED_DEFAULT
);

// --- Timing constants (fixed, no knobs; docs §6.2). -------------------------

/// How often the background task renews the lease.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10 * 60);
/// Reclaim TTL written into `reclaimable_after` on each heartbeat, in seconds.
const RECLAIM_TTL_SECS: i64 = 30 * 60;
/// Local lease age past which the generator self-poisons: `RECLAIM_TTL` minus a
/// margin covering twice the clock-skew tolerance plus one window (docs §6.4,
/// invariant 3).
const SELF_POISON_AFTER: Duration = Duration::from_secs((RECLAIM_TTL_SECS as u64) - 5 * 60);
/// Short deadline written at claim time, so a machine ID claimed by a worker
/// that crashes before its first heartbeat frees quickly. In seconds.
const BOOTLOOP_GRACE_SECS: i64 = 60;
/// Self-poison horizon for the brief window between a fresh claim and the first
/// heartbeat; strictly inside `BOOTLOOP_GRACE_SECS`.
const BOOTLOOP_SELF_POISON: Duration = Duration::from_secs(45);
/// Delay before the first heartbeat after a fresh claim; strictly inside the
/// bootloop grace so a healthy worker extends its deadline in time.
const FIRST_HEARTBEAT_DELAY: Duration = Duration::from_secs(20);
/// Retry delay after a transient heartbeat error or an unverified clock sample
/// (deadlines are left untouched; the age model still governs poisoning).
const HEARTBEAT_RETRY_BACKOFF: Duration = Duration::from_secs(30);
/// Retry delay while re-claiming after a lost lease.
const RECLAIM_RETRY_BACKOFF: Duration = Duration::from_secs(1);
/// Largest tolerated disagreement between this host's clock and the database's,
/// in milliseconds (docs §6.6). Also bound into the release statement, which
/// parks a floor further than this ahead of the database clock.
const MAX_CLOCK_SKEW_MS: i64 = 5_000;
/// Clock re-samples `build()` takes after an inconclusive claim sample.
const CLAIM_RESAMPLES: u32 = 3;
/// One timestamp window: the 1024 ms a Snowdrop timestamp counts (SPEC §3).
const WINDOW_MS: u64 = 1024;

// Compile-time proof of the timing invariants (docs §6.4).
const _: () = assert!(FIRST_HEARTBEAT_DELAY.as_secs() < BOOTLOOP_GRACE_SECS as u64);
const _: () = assert!(BOOTLOOP_SELF_POISON.as_secs() < BOOTLOOP_GRACE_SECS as u64);
const _: () = assert!(FIRST_HEARTBEAT_DELAY.as_secs() < BOOTLOOP_SELF_POISON.as_secs());
const _: () = assert!(HEARTBEAT_INTERVAL.as_secs() * 2 <= SELF_POISON_AFTER.as_secs());
const _: () = assert!(SELF_POISON_AFTER.as_secs() < RECLAIM_TTL_SECS as u64);
// Invariant 3: the poison margin covers 2 × max_clock_skew plus one window.
const _: () = assert!(
    (RECLAIM_TTL_SECS as u64 * 1000) - SELF_POISON_AFTER.as_millis() as u64
        >= 2 * MAX_CLOCK_SKEW_MS as u64 + WINDOW_MS
);
// Invariant 4: so does the thinnest deadline gap, a fresh claim's.
const _: () = assert!(
    2 * MAX_CLOCK_SKEW_MS as u64 + WINDOW_MS
        <= BOOTLOOP_GRACE_SECS as u64 * 1000 - BOOTLOOP_SELF_POISON.as_millis() as u64
);

/// SQL expression deriving the fencing token from `claimed_at`: a millisecond,
/// timezone-independent `bigint` (docs §5). `claimed_at` is stable for a lease's
/// life and rotates only on a re-claim, so this identifies one claim of a row.
const FENCING: &str = "to_char(claimed_at AT TIME ZONE 'UTC', 'YYYYMMDDHH24MISSMS')::bigint";

/// SQL expression sampling the database clock as Unix milliseconds (docs §6.6).
/// `clock_timestamp()`, not `NOW()`: the sample must fall inside the round trip
/// the worker brackets.
const DB_NOW_MS: &str = "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint";

/// A bare clock sample, for `build()`'s re-samples.
const SAMPLE_SQL: &str = formatcp!("SELECT {}", DB_NOW_MS);

// --- Clocks & the skew guard. ------------------------------------------------

fn unix_millis() -> u64 {
    // On a pre-1970 wall clock this returns 0, which makes the wall-clock
    // freshness check always pass and leaves only the monotonic deadline in
    // force. That is an absurd clock state (it breaks TLS, NTP, and much
    // else), the monotonic clock still bounds lease age, and the skew guard
    // refuses to record a deadline from such a clock, so we accept the
    // degraded — but not unsafe — check rather than complicating the API.
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The host's clocks read just before a claim or heartbeat statement (`t0`,
/// docs §6.6). Deadlines from a verified sample count from here on both clocks,
/// which precedes the database's `clock_timestamp()`, so the worker poisons
/// before the row's deadline.
#[derive(Debug, Clone, Copy)]
struct Anchor {
    mono: Instant,
    wall_ms: u64,
}

impl Anchor {
    fn now() -> Anchor {
        Anchor {
            mono: Instant::now(),
            wall_ms: unix_millis(),
        }
    }
}

/// A host-vs-database clock disagreement, as reported in `ClockSkew` errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Skew {
    /// Midpoint estimate, host minus database (positive: host ahead).
    offset_ms: i64,
    /// Width of the bracket, `t1 − t0`.
    rtt_ms: i64,
}

/// Outcome of one bracketed clock sample (docs §6.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sample {
    /// Every host reading the bracket allows is within tolerance of the
    /// database clock.
    Verified,
    /// The clocks disagree by more than the tolerance whatever the latency.
    Skewed(Skew),
    /// The round trip was too slow to decide.
    Inconclusive(Skew),
}

/// Classifies database clock reading `d`, taken while the host clock read
/// between `t0` and `t1` (all Unix ms).
fn classify(t0: u64, t1: u64, d: i64) -> Sample {
    let t0 = i64::try_from(t0).unwrap_or(i64::MAX);
    let t1 = i64::try_from(t1).unwrap_or(i64::MAX);
    let skew = Skew {
        offset_ms: (t0 + (t1 - t0) / 2).saturating_sub(d),
        rtt_ms: t1.saturating_sub(t0),
    };
    // A wall clock that stepped back inside the bracket proves nothing.
    if t1 < t0 {
        return Sample::Inconclusive(skew);
    }
    if t1.saturating_sub(MAX_CLOCK_SKEW_MS) <= d && d <= t0.saturating_add(MAX_CLOCK_SKEW_MS) {
        Sample::Verified
    } else if d < t0.saturating_sub(MAX_CLOCK_SKEW_MS) || d > t1.saturating_add(MAX_CLOCK_SKEW_MS) {
        Sample::Skewed(skew)
    } else {
        Sample::Inconclusive(skew)
    }
}

/// A claim's seed (docs §6.5): the row's handoff floor, raised to one window
/// below the earliest reading a verified holder's clock can show at the claim,
/// which bounds a successor's windows from below on the crash path (docs §6.4,
/// invariant 4). A negative column value is no floor.
fn claim_seed(row_floor: Option<i64>, db_now_ms: i64) -> Option<u64> {
    let derived = db_now_ms.saturating_sub(MAX_CLOCK_SKEW_MS + WINDOW_MS as i64);
    [row_floor, Some(derived)]
        .into_iter()
        .flatten()
        .filter(|&ms| ms >= 0)
        .max()
        .map(|ms| ms as u64)
}

// --- Claims & lease freshness state. -----------------------------------------

/// Source of claim numbers, shared by every lease in the process so that no
/// two claims share a number: a claim taken from one lease then fails
/// `confirm` on any other (docs §6.5).
static NEXT_CLAIM_NUMBER: AtomicU64 = AtomicU64::new(1);

fn next_claim_number() -> u64 {
    NEXT_CLAIM_NUMBER.fetch_add(1, Ordering::Relaxed)
}

/// One claim of a lease row, published as a unit (docs §6.5): identity is
/// immutable; the generator, the deadlines, which verified heartbeats extend,
/// and the confirmed high-water mark are updated atomically in place.
struct ClaimState {
    /// Process-wide claim number; unique to this claim, unlike the machine ID
    /// or the fencing token.
    number: u64,
    machine_id: MachineId,
    /// Fencing token for heartbeat/release `WHERE` clauses (docs §5).
    fencing: i64,
    /// The claim's seed, in Unix ms: confirmation requires IDs after it, and
    /// the high-water mark starts there.
    seed_ms: Option<u64>,
    /// The claim's one generator, shared by every handle to the claim.
    generator: IdGenerator,
    /// The ID space's epoch, for converting windows to Unix ms.
    epoch: Epoch,
    /// Fixed monotonic reference for `mono_deadline_nanos`.
    base: Instant,
    /// Set when a heartbeat finds the claim stolen (fencing mismatch).
    lost: AtomicBool,
    /// Monotonic self-poison deadline, as nanoseconds since `base`; `0` until
    /// a verified sample records one.
    mono_deadline_nanos: AtomicU64,
    /// Wall-clock self-poison deadline, as Unix milliseconds; `0` until a
    /// verified sample records one.
    wall_deadline_ms: AtomicU64,
    /// The release floor: the last millisecond of the highest window confirmed
    /// under this claim, starting at the seed.
    high_water_ms: AtomicU64,
}

impl ClaimState {
    /// A claim following `previous`, if any. On the same machine ID the
    /// generator is also seeded at or above what the previous claim's
    /// generator has stamped so far, so it does not re-stamp those windows;
    /// safety rests on the stored floor and the claim's seed (docs §6.5). Only
    /// the generator takes that value: the previous generator may have stamped
    /// windows that failed confirmation, which must not reach the claim's seed
    /// or its release floor.
    fn new(
        number: u64,
        claimed: &Claimed,
        epoch: Epoch,
        base: Instant,
        previous: Option<&ClaimState>,
    ) -> ClaimState {
        let mut generator_seed = claimed.seed_ms;
        if let Some(previous) = previous.filter(|p| p.machine_id == claimed.machine_id) {
            generator_seed = generator_seed.max(previous.generator.issued_through());
        }
        let builder = IdGenerator::builder(claimed.machine_id).epoch(epoch);
        let generator = match generator_seed {
            Some(ms) => builder.issued_through(ms).build(),
            None => builder.build(),
        };
        ClaimState {
            number,
            machine_id: claimed.machine_id,
            fencing: claimed.fencing,
            seed_ms: claimed.seed_ms,
            generator,
            epoch,
            base,
            lost: AtomicBool::new(false),
            mono_deadline_nanos: AtomicU64::new(0),
            wall_deadline_ms: AtomicU64::new(0),
            high_water_ms: AtomicU64::new(claimed.seed_ms.unwrap_or(0)),
        }
    }

    /// Records a self-poison deadline `valid_for` after `t0`, on both clocks.
    /// Only ever called with the `t0` of a verified, committed sample.
    fn record_expiry(&self, t0: Anchor, valid_for: Duration) {
        let mono = t0
            .mono
            .saturating_duration_since(self.base)
            .saturating_add(valid_for);
        self.mono_deadline_nanos
            .store(mono.as_nanos() as u64, Ordering::Release);
        self.wall_deadline_ms.store(
            t0.wall_ms.saturating_add(valid_for.as_millis() as u64),
            Ordering::Release,
        );
    }

    /// The floor this claim's release carries.
    fn floor(&self) -> i64 {
        i64::try_from(self.high_water_ms.load(Ordering::Acquire)).unwrap_or(i64::MAX)
    }
}

/// State shared between a [`PgMachineIdLease`] and its background task.
struct LeaseShared {
    /// The current claim, replaced as a whole on a re-claim.
    claim: Mutex<Arc<ClaimState>>,
    /// The current claim's number, for the hot-path check. Written under the
    /// `claim` lock, so a reader that sees a number finds that claim or a newer
    /// one in `claim`.
    claim_number: AtomicU64,
    /// Set while the latest clock sample is skewed (docs §6.6). The estimate
    /// it reported is stored before the flag is raised.
    skewed: AtomicBool,
    skew_offset_ms: AtomicI64,
    skew_rtt_ms: AtomicI64,
    epoch: Epoch,
    base: Instant,
}

impl LeaseShared {
    fn current(&self) -> Arc<ClaimState> {
        Arc::clone(&self.claim.lock().expect("claim lock poisoned"))
    }

    fn publish(&self, claim: ClaimState) {
        let mut current = self.claim.lock().expect("claim lock poisoned");
        self.claim_number.store(claim.number, Ordering::Release);
        *current = Arc::new(claim);
    }

    fn set_skew(&self, skew: Option<Skew>) {
        match skew {
            Some(skew) => {
                self.skew_offset_ms.store(skew.offset_ms, Ordering::Relaxed);
                self.skew_rtt_ms.store(skew.rtt_ms, Ordering::Relaxed);
                self.skewed.store(true, Ordering::Release);
            }
            None => self.skewed.store(false, Ordering::Release),
        }
    }

    /// Confirmation conditions 1 and 2 (docs §6.6): `claim` is current and
    /// fresh. Returns its wall-clock deadline, for condition 3.
    fn check_fresh(&self, claim: &ClaimState) -> Result<u64, PgGenerateError> {
        if self.skewed.load(Ordering::Acquire) {
            return Err(PgGenerateError::ClockSkew {
                offset_ms: self.skew_offset_ms.load(Ordering::Relaxed),
                rtt_ms: self.skew_rtt_ms.load(Ordering::Relaxed),
            });
        }
        if self.claim_number.load(Ordering::Acquire) != claim.number
            || claim.lost.load(Ordering::Acquire)
        {
            return Err(PgGenerateError::MachineIdLeaseLost);
        }
        let now_mono = claim.base.elapsed().as_nanos() as u64;
        if now_mono >= claim.mono_deadline_nanos.load(Ordering::Acquire) {
            return Err(PgGenerateError::MachineIdLeaseLost);
        }
        let wall_deadline = claim.wall_deadline_ms.load(Ordering::Acquire);
        if unix_millis() >= wall_deadline {
            return Err(PgGenerateError::MachineIdLeaseLost);
        }
        Ok(wall_deadline)
    }

    /// Confirms `id` against `claim` (docs §6.6) and raises the claim's
    /// high-water mark to the end of its window.
    fn confirm(&self, claim: &ClaimState, id: Id) -> Result<Id, PgGenerateError> {
        let wall_deadline = self.check_fresh(claim)?;
        let window_start = id.window_start_ms(claim.epoch);
        // 3: judged by the ID's value, so neither a pause nor a clock step
        // between stamp and confirmation lets a late window through.
        if window_start + WINDOW_MS > wall_deadline {
            return Err(PgGenerateError::MachineIdLeaseLost);
        }
        // 4: rejects a generator built without the seed or for another
        // machine ID, which would otherwise repeat a predecessor's IDs.
        if id.machine_id() != claim.machine_id
            || claim.seed_ms.is_some_and(|seed| window_start <= seed)
        {
            return Err(PgGenerateError::MachineIdLeaseLost);
        }
        claim
            .high_water_ms
            .fetch_max(window_start + WINDOW_MS - 1, Ordering::AcqRel);
        Ok(id)
    }
}

// --- Schema-name validation & SQL construction. ----------------------------

/// Validates a schema name. It is interpolated as a (quoted) SQL identifier —
/// schema names cannot be bound parameters — so it must be a single allowlisted
/// identifier: ASCII letters/digits/underscore, not starting with a digit, at
/// most 63 bytes. Quoting lets reserved words (e.g. `order`) work and makes
/// matching case-sensitive.
fn validate_schema_name(name: &str) -> Result<(), PgLeaseError> {
    let invalid = || PgLeaseError::InvalidSchemaName(name.to_string());
    if name.is_empty() || name.len() > 63 {
        return Err(invalid());
    }
    let mut chars = name.chars();
    let first = chars.next().expect("non-empty checked above");
    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(invalid());
    }
    if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(invalid());
    }
    Ok(())
}

/// The quoted, schema-qualified lease table reference, e.g.
/// `"public"."snowdrop_machine_id_leases"`. `schema` must already be validated.
fn qualified(schema: &str) -> String {
    format!("\"{schema}\".\"{LEASES_TABLE}\"")
}

/// Race-safe provisioning DDL for `auto_provision` — the concurrent first-boot
/// path. Each `CREATE` is its own `BEGIN … EXCEPTION` sub-block that swallows
/// both the already-committed error (`duplicate_schema` / `duplicate_table`) and
/// the `unique_violation` a simultaneous creator hits on the `pg_namespace` /
/// `pg_class` unique index, so N instances creating at once all succeed. A
/// table missing the floor column gains it. Seeding is separate
/// ([`seeding_ddl`]).
fn provision_sql(schema: &str) -> String {
    let table = qualified(schema);
    // `public` always exists; creating it needs `CREATE`-on-database that the
    // role may lack, so skip it.
    let schema_block = if schema == DEFAULT_SCHEMA {
        String::new()
    } else {
        format!(
            "BEGIN CREATE SCHEMA \"{schema}\"; \
             EXCEPTION WHEN duplicate_schema OR unique_violation THEN NULL; END; "
        )
    };
    // The column check comes first so a steady-state boot takes no ACCESS
    // EXCLUSIVE lock; concurrent upgraders serialize on the ALTER's lock, and
    // IF NOT EXISTS turns the loser into a no-op (docs §4.1).
    format!(
        "DO $$ \
         BEGIN \
             {schema_block}\
             BEGIN \
                 CREATE TABLE {table} ({LEASES_COLUMNS}) WITH (fillfactor = 70); \
             EXCEPTION \
                 WHEN duplicate_table OR unique_violation THEN NULL; \
             END; \
             IF NOT EXISTS ( \
                 SELECT 1 FROM pg_attribute \
                 WHERE attrelid = '{table}'::regclass \
                   AND attname = '{FLOOR_COLUMN_NAME}' AND NOT attisdropped \
             ) THEN \
                 ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {FLOOR_COLUMN}; \
             END IF; \
         END $$;"
    )
}

/// Idempotent DDL for a one-time migration: creates the schema (unless the
/// default `public`) and the table if absent, and adds any column an existing
/// table lacks. Not race-safe — intended to run once during a migration/deploy,
/// not concurrently from many instances (use `auto_provision` for that).
fn schema_ddl(schema: &str) -> String {
    let table = qualified(schema);
    let schema_stmt = if schema == DEFAULT_SCHEMA {
        String::new()
    } else {
        format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\"; ")
    };
    format!(
        "{schema_stmt}\
         CREATE TABLE IF NOT EXISTS {table} ({LEASES_COLUMNS}) WITH (fillfactor = 70); \
         ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {FLOOR_COLUMN};"
    )
}

/// Idempotent seed: inserts the 1024 machine-ID rows. No-op on re-run and safe
/// under concurrency (`ON CONFLICT DO NOTHING`).
fn seeding_ddl(schema: &str) -> String {
    let table = qualified(schema);
    format!(
        "INSERT INTO {table} (machine_id) SELECT generate_series(0, 1023) \
         ON CONFLICT (machine_id) DO NOTHING;"
    )
}

/// The claim statement (`table` is the quoted, qualified reference; docs §4.2).
/// A CTE picks the lowest free row with `FOR UPDATE SKIP LOCKED` and claims it;
/// the outer `SELECT` also reports whether the table has any seed rows, so a
/// caller can tell "nothing claimed because the table is empty" from "…because
/// every machine ID is leased". Always returns exactly one row, carrying the
/// row's handoff floor and a database clock sample.
///
/// Writes use `clock_timestamp()`, which runs after the worker's `t0`; the
/// candidate predicate keeps `NOW()`, since an earlier "now" can only make a
/// row look claimable later.
fn claim_sql(table: &str) -> String {
    format!(
        "WITH candidate AS ( \
             SELECT machine_id FROM {table} \
             WHERE machine_id BETWEEN 0 AND 1023 \
               AND (reclaimable_after IS NULL OR reclaimable_after <= NOW()) \
             ORDER BY machine_id ASC LIMIT 1 FOR UPDATE SKIP LOCKED \
         ), \
         claimed AS ( \
             UPDATE {table} \
             SET claimed_at = clock_timestamp(), \
                 reclaimable_after = clock_timestamp() + $1 * INTERVAL '1 second' \
             WHERE machine_id = (SELECT machine_id FROM candidate) \
             RETURNING machine_id, {FENCING} AS fencing_token, {FLOOR_COLUMN_NAME} \
         ) \
         SELECT (SELECT machine_id FROM claimed) AS machine_id, \
                (SELECT fencing_token FROM claimed) AS fencing_token, \
                (SELECT {FLOOR_COLUMN_NAME} FROM claimed) AS {FLOOR_COLUMN_NAME}, \
                EXISTS (SELECT 1 FROM {table} WHERE machine_id BETWEEN 0 AND 1023) AS seeded, \
                {DB_NOW_MS} AS db_now_ms"
    )
}

/// The heartbeat (docs §4.3): pushes the deadline out to the full TTL, fenced
/// on `claimed_at`, and samples the database clock. No row ⇒ stolen.
fn heartbeat_sql(table: &str) -> String {
    format!(
        "UPDATE {table} SET reclaimable_after = clock_timestamp() + $1 * INTERVAL '1 second' \
         WHERE machine_id = $2 AND {FENCING} = $3 \
         RETURNING {DB_NOW_MS} AS db_now_ms"
    )
}

/// The fenced release (docs §4.4). `$3` is the holder's floor (`NULL` for
/// none); `GREATEST` ignores `NULL` and never lowers the stored floor. Every
/// `SET` expression reads the pre-update row. A floor more than `$4` ms (the
/// skew tolerance) ahead of the database clock parks the row until the
/// database clock reaches it; otherwise the row is claimable at once.
fn release_sql(table: &str) -> String {
    format!(
        "UPDATE {table} \
         SET {FLOOR_COLUMN_NAME} = GREATEST({FLOOR_COLUMN_NAME}, $3), \
             claimed_at = NULL, \
             reclaimable_after = CASE \
                 WHEN GREATEST({FLOOR_COLUMN_NAME}, $3) \
                      > (EXTRACT(EPOCH FROM NOW()) * 1000)::bigint + $4 \
                 THEN TIMESTAMPTZ 'epoch' \
                      + GREATEST({FLOOR_COLUMN_NAME}, $3) * INTERVAL '1 millisecond' \
                 ELSE NULL \
             END \
         WHERE machine_id = $1 AND {FENCING} = $2"
    )
}

/// A claimed row and the clock sample its statement took.
struct Claimed {
    machine_id: MachineId,
    fencing: i64,
    seed_ms: Option<u64>,
    t0: Anchor,
    sample: Sample,
}

/// Outcome of a claim attempt.
enum ClaimOutcome {
    /// Claimed a machine ID (committed).
    Got(Claimed),
    /// The table exists but has no machine-ID rows in `0..=1023`.
    NotSeeded,
    /// Every machine ID in range is currently leased.
    Exhausted,
}

/// Runs one claim, pinning READ COMMITTED for this transaction so the caller's
/// database default cannot make the `SKIP LOCKED` claim throw serialization
/// failures. Returns only after `COMMIT` succeeds, so a caller that records a
/// deadline from the result records it for a durable claim.
async fn claim_once(pool: &PgPool, claim: &str) -> Result<ClaimOutcome, sqlx::Error> {
    let mut tx = pool.begin().await?;
    // Transaction-scoped (not session-scoped): safe under transaction pooling.
    sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await?;
    // The bracket is taken around the statement alone, after the connection
    // is acquired and the transaction begun, so a slow pool cannot widen it.
    let t0 = Anchor::now();
    // `table` inside `claim` is built from validated + quoted identifiers; the
    // rest is a static template, so asserting SQL-safety is sound.
    let (machine_id, fencing, floor, seeded, db_now_ms): (
        Option<i16>,
        Option<i64>,
        Option<i64>,
        bool,
        i64,
    ) = sqlx::query_as(sqlx::AssertSqlSafe(claim))
        .bind(BOOTLOOP_GRACE_SECS)
        .fetch_one(&mut *tx)
        .await?;
    let t1 = unix_millis();
    tx.commit().await?;
    Ok(match (machine_id, fencing) {
        (Some(id), Some(token)) => ClaimOutcome::Got(Claimed {
            machine_id: MachineId::new(id as u16).expect("claim picks only 0..=1023"),
            fencing: token,
            seed_ms: claim_seed(floor, db_now_ms),
            t0,
            sample: classify(t0.wall_ms, t1, db_now_ms),
        }),
        _ if !seeded => ClaimOutcome::NotSeeded,
        _ => ClaimOutcome::Exhausted,
    })
}

/// Renews the lease. `None` means the lease was stolen; otherwise the renewal
/// has committed and the clock sample says what the worker may record.
async fn heartbeat_once(
    pool: &PgPool,
    heartbeat: &str,
    claim: &ClaimState,
) -> Result<Option<(Anchor, Sample)>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await?;
    let t0 = Anchor::now();
    let db_now_ms: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(heartbeat))
        .bind(RECLAIM_TTL_SECS)
        .bind(claim.machine_id.get() as i16)
        .bind(claim.fencing)
        .fetch_optional(&mut *tx)
        .await?;
    let t1 = unix_millis();
    tx.commit().await?;
    Ok(db_now_ms.map(|d| (t0, classify(t0.wall_ms, t1, d))))
}

/// A bracketed `SELECT clock_timestamp()`, for re-checking an inconclusive
/// claim sample.
async fn sample_clock(pool: &PgPool) -> Result<Sample, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    let t0 = unix_millis();
    let d: i64 = sqlx::query_scalar(SAMPLE_SQL).fetch_one(&mut *conn).await?;
    Ok(classify(t0, unix_millis(), d))
}

/// Runs the fenced release, carrying `floor` (docs §4.4).
async fn release_once(
    pool: &PgPool,
    release: &str,
    machine_id: MachineId,
    fencing: i64,
    floor: Option<i64>,
) -> Result<(), sqlx::Error> {
    sqlx::query(sqlx::AssertSqlSafe(release))
        .bind(machine_id.get() as i16)
        .bind(fencing)
        .bind(floor)
        .bind(MAX_CLOCK_SKEW_MS)
        .execute(pool)
        .await?;
    Ok(())
}

/// The delay before a fresh claim's first heartbeat, counted from the claim's
/// `t0` like its deadlines, so time spent after the claim statement (such as
/// `build()`'s re-samples) cannot push the heartbeat past them.
fn first_heartbeat_after(t0: Anchor) -> Duration {
    FIRST_HEARTBEAT_DELAY.saturating_sub(t0.mono.elapsed())
}

/// Runs `work` unless the lease is dropped first: `None` if it was, with
/// `work` abandoned where it stood. Once this returns `None`, `dropped` is
/// complete and must not be polled again.
async fn unless_dropped<F: Future>(
    work: F,
    dropped: &mut oneshot::Receiver<()>,
) -> Option<F::Output> {
    let mut work = pin!(work);
    poll_fn(|cx| {
        if Pin::new(&mut *dropped).poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        work.as_mut().poll(cx).map(Some)
    })
    .await
}

/// The background lease task: heartbeats on a schedule, self-heals a lost lease
/// by re-claiming, and lets transient errors fall through to age-based poison.
/// The first heartbeat comes after `first`.
///
/// It releases too (docs §4.4). `dropped` resolves when the lease is dropped.
/// The task then stops waiting, and abandons a heartbeat in flight: a
/// heartbeat is fenced and writes only a deadline, which the release clears.
/// A claim in flight runs to completion and is published first, because a
/// claim that committed unpublished would stay held to its deadline. The task
/// then releases whatever claim is current, once, and exits.
async fn run_lease_task(
    pool: PgPool,
    table: String,
    shared: Arc<LeaseShared>,
    first: Duration,
    mut dropped: oneshot::Receiver<()>,
) {
    let heartbeat = heartbeat_sql(&table);
    let claim_sql = claim_sql(&table);
    let mut next = first;
    loop {
        if unless_dropped(tokio::time::sleep(next), &mut dropped)
            .await
            .is_none()
        {
            break;
        }
        let claim = shared.current();
        let beat = heartbeat_once(&pool, &heartbeat, &claim);
        let Some(beat) = unless_dropped(beat, &mut dropped).await else {
            break;
        };
        next = match beat {
            Ok(Some((t0, Sample::Verified))) => {
                claim.record_expiry(t0, SELF_POISON_AFTER);
                shared.set_skew(None);
                HEARTBEAT_INTERVAL
            }
            Ok(Some((_, Sample::Skewed(skew)))) => {
                // The row is renewed, but a deadline from this clock cannot
                // be trusted: record none, and poison until a later sample
                // is verified (docs §6.6).
                shared.set_skew(Some(skew));
                HEARTBEAT_RETRY_BACKOFF
            }
            // Inconclusive or failed: leave deadlines and skew state alone
            // (age-based poison still governs) and retry sooner.
            Ok(Some((_, Sample::Inconclusive(_)))) | Err(_) => HEARTBEAT_RETRY_BACKOFF,
            Ok(None) => {
                // The lease was stolen (fencing token rotated).
                claim.lost.store(true, Ordering::Release);
                match reacquire(&pool, &claim_sql, &shared, &mut dropped).await {
                    // A fresh claim is only valid for the bootloop grace (and
                    // an unverified one not at all), so heartbeat again
                    // promptly.
                    Some(t0) => first_heartbeat_after(t0),
                    None => break,
                }
            }
        };
    }
    // The lease is dropped, so no `confirm` can raise the floor any further:
    // it is final. A claim that issued nothing carries its seed, which
    // `GREATEST` cannot use to lower the stored floor.
    let claim = shared.current();
    let _ = release_once(
        &pool,
        &release_sql(&table),
        claim.machine_id,
        claim.fencing,
        Some(claim.floor()),
    )
    .await;
}

/// Re-claims any free machine ID after a lost lease, retrying until one is
/// free or the lease is dropped, and publishes it as the lease's current
/// claim. A claim whose clock sample is not verified is kept but poisoned with
/// `ClockSkew`, and records no deadline, so it issues nothing until a
/// heartbeat verifies the clock (docs §6.6). Returns the claim's `t0`, or
/// `None` if the lease is dropped during a retry delay. An attempt in flight
/// is never abandoned.
async fn reacquire(
    pool: &PgPool,
    claim_sql: &str,
    shared: &LeaseShared,
    dropped: &mut oneshot::Receiver<()>,
) -> Option<Anchor> {
    loop {
        match claim_once(pool, claim_sql).await {
            Ok(ClaimOutcome::Got(claimed)) => {
                let previous = shared.current();
                let claim = ClaimState::new(
                    next_claim_number(),
                    &claimed,
                    shared.epoch,
                    shared.base,
                    Some(&previous),
                );
                match claimed.sample {
                    Sample::Verified => {
                        claim.record_expiry(claimed.t0, BOOTLOOP_SELF_POISON);
                        shared.publish(claim);
                        shared.set_skew(None);
                    }
                    Sample::Skewed(skew) | Sample::Inconclusive(skew) => {
                        shared.set_skew(Some(skew));
                        shared.publish(claim);
                    }
                }
                return Some(claimed.t0);
            }
            // Not seeded, exhausted, or a transient error: stay poisoned, retry.
            Ok(ClaimOutcome::NotSeeded) | Ok(ClaimOutcome::Exhausted) | Err(_) => {
                let delay = tokio::time::sleep(RECLAIM_RETRY_BACKOFF);
                unless_dropped(delay, dropped).await?;
            }
        }
    }
}

/// Checks a claim's sample in `build()` (docs §6.6), re-sampling an
/// inconclusive one up to [`CLAIM_RESAMPLES`] times. A re-sample only verifies
/// the clock: the claim's own `t0` and `db_now_ms` still anchor its deadline
/// and seed.
async fn verify_claim_sample(pool: &PgPool, first: Sample) -> Result<(), PgLeaseError> {
    let mut sample = first;
    let mut resamples = 0;
    loop {
        match sample {
            Sample::Verified => return Ok(()),
            Sample::Inconclusive(_) if resamples < CLAIM_RESAMPLES => {
                resamples += 1;
                sample = sample_clock(pool).await?;
            }
            Sample::Skewed(skew) | Sample::Inconclusive(skew) => {
                return Err(PgLeaseError::ClockSkew {
                    offset_ms: skew.offset_ms,
                    rtt_ms: skew.rtt_ms,
                });
            }
        }
    }
}

// --- PgMachineIdLease -------------------------------------------------------

/// A leased machine ID, kept alive by a background heartbeat task.
///
/// The lease is a guard: hold it for as long as any generator uses its machine
/// ID. Dropping it signals the background task, which abandons a heartbeat in
/// flight, lets a claim in flight finish, and then best-effort releases the
/// current claim's row, handing the next holder a floor: the end of the
/// highest window the claim confirmed, or the claim's seed if it confirmed
/// none. The lease may be dropped anywhere, inside a Tokio runtime or not; the
/// release runs on the runtime that built the lease, the next time that
/// runtime runs its tasks, and if the runtime stops first, the row's deadline
/// frees it instead.
///
/// After a lost lease the background task may re-acquire a different machine
/// ID, as a new *claim*. [`PgIdGenerator`] follows claims for you. To issue
/// IDs from a bare lease, issue from the current [`claim`](Self::claim)'s
/// generator, take the claim again whenever
/// [`claim_number`](Self::claim_number) changes, and pass every ID through
/// [`confirm`](Self::confirm) with the claim whose generator stamped it:
///
/// ```no_run
/// # async fn example(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
/// use snowdrop_id_postgres::PgMachineIdLease;
///
/// let lease = PgMachineIdLease::builder(pool).build().await?;
///
/// // For each ID: take the current claim, generate from its generator, and
/// // confirm against that claim before use.
/// let claim = lease.claim();
/// let id = lease.confirm(&claim, claim.generator().generate()?)?; // Err: discard and retry
/// # Ok(())
/// # }
/// ```
///
/// Every handle to a claim shares the claim's one generator, so callers on
/// any number of threads can take the claim this way. On a hot path, keep the
/// [`LeaseClaim`] and take it again only when
/// [`claim_number`](Self::claim_number) changes.
pub struct PgMachineIdLease {
    shared: Arc<LeaseShared>,
    table: String,
    /// Never sent on. Dropping it, with the lease, resolves the background
    /// task's receiver, and the task then releases the lease (docs §4.4).
    _release_on_drop: oneshot::Sender<()>,
}

impl PgMachineIdLease {
    /// Creates a lease from `pool` with defaults, claiming the lowest free
    /// machine ID and starting its background heartbeat. Uses the
    /// `snowdrop_machine_id_leases` table in the [`DEFAULT_SCHEMA`], which must
    /// already exist (auto-provisioning is off by default — see
    /// [`auto_provision`](PgMachineIdLeaseBuilder::auto_provision)). For custom
    /// options use [`builder`](Self::builder).
    pub async fn new(pool: PgPool) -> Result<PgMachineIdLease, PgLeaseError> {
        PgMachineIdLease::builder(pool).build().await
    }

    /// Starts building a lease with a custom schema, provisioning behavior, or
    /// epoch.
    pub fn builder(pool: PgPool) -> PgMachineIdLeaseBuilder {
        PgMachineIdLeaseBuilder {
            pool,
            schema: DEFAULT_SCHEMA.to_string(),
            auto_provision: false,
            epoch: Epoch::DEFAULT,
        }
    }

    /// The currently leased machine ID (may change after a lost lease).
    pub fn machine_id(&self) -> MachineId {
        self.shared.current().machine_id
    }

    /// The current claim: issue from its [`LeaseClaim::generator`], and
    /// confirm that generator's IDs against it.
    pub fn claim(&self) -> LeaseClaim {
        LeaseClaim(self.shared.current())
    }

    /// The current claim's number, a cheap check for whether
    /// [`claim`](Self::claim) has changed since it was last taken. Numbers are
    /// unique within the process, so claims of different leases never share
    /// one.
    pub fn claim_number(&self) -> u64 {
        self.shared.claim_number.load(Ordering::Acquire)
    }

    /// Confirms an ID generated under `claim` before it is used (docs §6.6).
    ///
    /// Passes only if `claim` is still the current claim, the lease is
    /// provably fresh, the ID's timestamp window ends by the claim's
    /// self-poison deadline, and the ID carries the claim's machine ID in a
    /// window after the claim's seed. On success the ID becomes part of the
    /// floor this lease's release hands on. On failure, discard the ID: the
    /// error is [`PgGenerateError::ClockSkew`] while the host clock is out of
    /// tolerance, otherwise [`PgGenerateError::MachineIdLeaseLost`]; if
    /// [`claim_number`](Self::claim_number) has changed, take the new claim
    /// and retry.
    ///
    /// It does not check which generator stamped the ID: IDs from a second
    /// generator built by hand for the claim's machine ID, with its seed, pass
    /// too and can repeat the claim's own. Issue only from
    /// [`LeaseClaim::generator`].
    pub fn confirm(&self, claim: &LeaseClaim, id: Id) -> Result<Id, PgGenerateError> {
        self.shared.confirm(&claim.0, id)
    }

    /// `true` while the lease is not provably held — poisoned by a detected
    /// steal or a clock disagreeing with the database's, or aged past its
    /// self-poison horizon without a confirmed heartbeat. No ID is confirmed
    /// while this is `true`.
    pub fn is_poisoned(&self) -> bool {
        self.shared.check_fresh(&self.shared.current()).is_err()
    }

    /// Idempotent DDL that creates the lease schema (unless the default `public`)
    /// and table in [`DEFAULT_SCHEMA`], for callers who provision it through
    /// their own migrations rather than
    /// [`auto_provision`](PgMachineIdLeaseBuilder::auto_provision). Re-running
    /// it upgrades a table created by an older version (`ALTER TABLE … ADD
    /// COLUMN IF NOT EXISTS`), so the role running it must own the table, even
    /// when there is nothing to add. Run it once — it is not concurrency-safe
    /// (`auto_provision` is) — and pair it with
    /// [`seeding_sql`](Self::seeding_sql). Use
    /// [`schema_sql_with_schema`](Self::schema_sql_with_schema) for a custom schema.
    pub fn schema_sql() -> &'static str {
        SCHEMA_SQL
    }

    /// Like [`schema_sql`](Self::schema_sql), but for a custom schema.
    pub fn schema_sql_with_schema(schema: &str) -> Result<String, PgLeaseError> {
        validate_schema_name(schema)?;
        Ok(schema_ddl(schema))
    }

    /// Idempotent DML that seeds the lease table's 1024 machine-ID rows in
    /// [`DEFAULT_SCHEMA`]. Run it after [`schema_sql`](Self::schema_sql); safe to
    /// re-run. Use [`seeding_sql_with_schema`](Self::seeding_sql_with_schema) for
    /// a custom schema.
    pub fn seeding_sql() -> &'static str {
        SEEDING_SQL
    }

    /// Like [`seeding_sql`](Self::seeding_sql), but for a custom schema.
    pub fn seeding_sql_with_schema(schema: &str) -> Result<String, PgLeaseError> {
        validate_schema_name(schema)?;
        Ok(seeding_ddl(schema))
    }
}

impl fmt::Debug for PgMachineIdLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PgMachineIdLease")
            .field("machine_id", &self.machine_id())
            .field("claim_number", &self.claim_number())
            .field("table", &self.table)
            .field("poisoned", &self.is_poisoned())
            .finish_non_exhaustive()
    }
}

/// A handle to one claim of a [`PgMachineIdLease`]'s row: the machine ID, the
/// seed, and the claim's one generator, fixed for the claim's life. Cheap to
/// clone; every handle to a claim shares its generator.
///
/// Every ID generated under a claim must pass
/// [`PgMachineIdLease::confirm`] with that claim before it is used.
#[derive(Clone)]
pub struct LeaseClaim(Arc<ClaimState>);

impl LeaseClaim {
    /// The claim's machine ID.
    pub fn machine_id(&self) -> MachineId {
        self.0.machine_id
    }

    /// The claim's number, unique within the process: it tells claims of the
    /// same machine ID apart, and claims of different leases never share one.
    pub fn number(&self) -> u64 {
        self.0.number
    }

    /// The claim's seed, as Unix milliseconds: IDs may already exist in every
    /// window up to and including the one containing it (see
    /// [`IdGeneratorBuilder::issued_through`](snowdrop_id::IdGeneratorBuilder::issued_through)).
    pub fn issued_through(&self) -> Option<u64> {
        self.0.seed_ms
    }

    /// The claim's generator, with its machine ID and the lease's epoch,
    /// seeded at or above the claim's seed. Every handle to the claim returns
    /// this same generator, so it can be shared by everything issuing under
    /// the claim.
    ///
    /// Its first ID may wait for the seed's window to pass (normally not at
    /// all, at most about a window after a handoff between agreeing clocks).
    pub fn generator(&self) -> &IdGenerator {
        &self.0.generator
    }
}

impl fmt::Debug for LeaseClaim {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LeaseClaim")
            .field("machine_id", &self.machine_id())
            .field("number", &self.number())
            .field("issued_through", &self.issued_through())
            .finish_non_exhaustive()
    }
}

/// Builder for a [`PgMachineIdLease`].
#[derive(Debug, Clone)]
pub struct PgMachineIdLeaseBuilder {
    pool: PgPool,
    schema: String,
    auto_provision: bool,
    epoch: Epoch,
}

impl PgMachineIdLeaseBuilder {
    /// Sets the schema holding the lease table (default [`DEFAULT_SCHEMA`],
    /// `public`). Independent ID spaces in one database use distinct schemas.
    /// The name is quoted, so reserved words work and matching is case-sensitive.
    ///
    /// Returns [`PgLeaseError::InvalidSchemaName`] unless `name` is a single
    /// valid SQL identifier.
    pub fn schema_name(mut self, name: &str) -> Result<PgMachineIdLeaseBuilder, PgLeaseError> {
        validate_schema_name(name)?;
        self.schema = name.to_string();
        Ok(self)
    }

    /// Opts into creating the schema (unless `public`), table, and seed rows if
    /// absent (default `false`), race-safely across concurrent first boots. It
    /// also adds any column a table created by an older version lacks, which
    /// needs the role to own the table.
    ///
    /// Off by default: creating a table needs DDL rights — and a non-`public`
    /// schema needs `CREATE` on the database — which many production roles lack.
    /// Prefer provisioning from [`schema_sql`](PgMachineIdLease::schema_sql) +
    /// [`seeding_sql`](PgMachineIdLease::seeding_sql) in your migrations; enable
    /// this only where the connecting role may run DDL.
    pub fn auto_provision(mut self, yes: bool) -> PgMachineIdLeaseBuilder {
        self.auto_provision = yes;
        self
    }

    /// Sets the epoch of the ID space the lease serves (default
    /// [`Epoch::DEFAULT`]). [`confirm`](PgMachineIdLease::confirm) uses it to
    /// convert an ID's timestamp window to wall-clock time, and every claim's
    /// [`LeaseClaim::generator`] uses it.
    pub fn epoch(mut self, epoch: Epoch) -> PgMachineIdLeaseBuilder {
        self.epoch = epoch;
        self
    }

    /// Provisions (if enabled), claims the lowest free machine ID, checks this
    /// host's clock against the database's, and spawns the heartbeat task.
    ///
    /// Fails with [`PgLeaseError::ClockSkew`] if the clocks disagree by more
    /// than 5 s, after releasing the claimed row.
    pub async fn build(self) -> Result<PgMachineIdLease, PgLeaseError> {
        if self.auto_provision {
            sqlx::query(sqlx::AssertSqlSafe(provision_sql(&self.schema)))
                .execute(&self.pool)
                .await?;
            sqlx::query(sqlx::AssertSqlSafe(seeding_ddl(&self.schema)))
                .execute(&self.pool)
                .await?;
        }
        let table = qualified(&self.schema);
        let base = Instant::now();
        let claimed = match claim_once(&self.pool, &claim_sql(&table)).await? {
            ClaimOutcome::Got(claimed) => claimed,
            ClaimOutcome::NotSeeded => return Err(PgLeaseError::TableNotSeeded),
            ClaimOutcome::Exhausted => return Err(PgLeaseError::NoMachineIdAvailable),
        };

        if let Err(e) = verify_claim_sample(&self.pool, claimed.sample).await {
            // This is the claim's only release: no lease, and so no
            // background task, exists yet to release it again (docs §4.4). It
            // issued nothing, so it carries no floor and leaves its
            // predecessor's intact.
            let _ = release_once(
                &self.pool,
                &release_sql(&table),
                claimed.machine_id,
                claimed.fencing,
                None,
            )
            .await;
            return Err(e);
        }

        // `claim_once` returned after COMMIT, so the deadline is recorded for a
        // durable claim, anchored at the claim's own `t0`.
        let claim = ClaimState::new(next_claim_number(), &claimed, self.epoch, base, None);
        claim.record_expiry(claimed.t0, BOOTLOOP_SELF_POISON);
        let shared = Arc::new(LeaseShared {
            claim_number: AtomicU64::new(claim.number),
            claim: Mutex::new(Arc::new(claim)),
            skewed: AtomicBool::new(false),
            skew_offset_ms: AtomicI64::new(0),
            skew_rtt_ms: AtomicI64::new(0),
            epoch: self.epoch,
            base,
        });

        let (release_on_drop, dropped) = oneshot::channel();
        tokio::spawn(run_lease_task(
            self.pool,
            table.clone(),
            Arc::clone(&shared),
            first_heartbeat_after(claimed.t0),
            dropped,
        ));
        Ok(PgMachineIdLease {
            shared,
            table,
            _release_on_drop: release_on_drop,
        })
    }
}

// --- PgIdGenerator ----------------------------------------------------------

/// An [`IdGenerator`] whose machine ID is leased from Postgres, for clusters
/// with no static machine-ID assignment.
///
/// Owns a [`PgMachineIdLease`] and follows its claims: if the lease re-acquires
/// a machine ID after a lost lease, the generator moves to the new claim's
/// generator transparently. Every ID is confirmed against the lease before it is
/// returned, so the generator refuses to issue
/// ([`PgGenerateError::MachineIdLeaseLost`] or [`PgGenerateError::ClockSkew`])
/// whenever the lease is not provably held.
pub struct PgIdGenerator {
    lease: PgMachineIdLease,
    /// The claim IDs are issued under, cached so the hot path takes only a
    /// read lock (docs §6.5).
    claim: RwLock<LeaseClaim>,
}

/// One step of generation: an ID, or a wait before the next step.
enum Step {
    Id(Id),
    Wait(Duration),
}

impl PgIdGenerator {
    /// Creates a generator from `pool` with defaults and the default [`Epoch`]:
    /// leases the lowest free machine ID and starts its background heartbeat. For
    /// custom options use [`builder`](Self::builder).
    pub async fn new(pool: PgPool) -> Result<PgIdGenerator, PgLeaseError> {
        PgIdGenerator::builder(pool).build().await
    }

    /// Starts building a generator with a custom schema, provisioning behavior,
    /// or epoch.
    pub fn builder(pool: PgPool) -> PgIdGeneratorBuilder {
        PgIdGeneratorBuilder {
            lease: PgMachineIdLease::builder(pool),
        }
    }

    /// Generates the next ID, blocking through any wait for a new window: the
    /// (rare) sequence exhaustion, and the first ID after a handoff, which may
    /// wait out the previous holder's floor. Async callers should prefer
    /// [`generate_async`](Self::generate_async).
    ///
    /// Fails with [`PgGenerateError::MachineIdLeaseLost`] while the lease is not
    /// confirmed held, and [`PgGenerateError::ClockSkew`] while this host's
    /// clock disagrees with the database's.
    pub fn generate(&self) -> Result<Id, PgGenerateError> {
        loop {
            match self.step()? {
                Step::Id(id) => return Ok(id),
                Step::Wait(wait) => std::thread::sleep(wait),
            }
        }
    }

    /// Generates the next ID, awaiting instead of blocking on any wait for a
    /// new window. Semantics are otherwise identical to
    /// [`generate`](Self::generate).
    pub async fn generate_async(&self) -> Result<Id, PgGenerateError> {
        loop {
            match self.step()? {
                Step::Id(id) => return Ok(id),
                Step::Wait(wait) => tokio::time::sleep(wait).await,
            }
        }
    }

    /// The currently leased machine ID (may change after a lost lease).
    pub fn machine_id(&self) -> MachineId {
        self.lease.machine_id()
    }

    /// The epoch IDs are generated against.
    pub fn epoch(&self) -> Epoch {
        self.lease.shared.epoch
    }

    /// The underlying lease.
    pub fn lease(&self) -> &PgMachineIdLease {
        &self.lease
    }

    /// `true` while the lease is not confirmed held; see
    /// [`PgMachineIdLease::is_poisoned`].
    pub fn is_poisoned(&self) -> bool {
        self.lease.is_poisoned()
    }

    /// One generation step, retried once on a new claim if it failed because
    /// the claim changed underneath it (docs §6.6).
    fn step(&self) -> Result<Step, PgGenerateError> {
        match self.attempt() {
            Err((number, _)) if self.lease.claim_number() != number => {
                self.attempt().map_err(|(_, e)| e)
            }
            result => result.map_err(|(_, e)| e),
        }
    }

    /// Generates and confirms one ID under the cached claim. A wait is capped
    /// at one window, so the caller re-checks freshness at least that often
    /// (a clock stepped back cannot park it in one long sleep). Errors carry
    /// the number of the claim they were judged against.
    fn attempt(&self) -> Result<Step, (u64, PgGenerateError)> {
        self.with_claim(|claim| {
            let claim = &claim.0;
            let fail = |e| (claim.number, e);
            // Refuse up front so a poisoned lease fails fast and consumes no
            // sequence values; confirmation is what makes an ID safe.
            self.lease.shared.check_fresh(claim).map_err(fail)?;
            match claim.generator.try_generate() {
                Ok(id) => self
                    .lease
                    .shared
                    .confirm(claim, id)
                    .map(Step::Id)
                    .map_err(fail),
                Err(TryGenerateError::SequenceExhausted { retry_after }) => Ok(Step::Wait(
                    retry_after.min(Duration::from_millis(WINDOW_MS)),
                )),
                // EpochExhausted — and any future terminal variant of the
                // `#[non_exhaustive]` `TryGenerateError` — is permanent.
                Err(_) => Err(fail(PgGenerateError::EpochExhausted)),
            }
        })
    }

    /// Runs `f` on the cached claim, taking the lease's current claim first if
    /// the claim number has changed. Never holds the lock across an await
    /// point.
    fn with_claim<R>(&self, f: impl FnOnce(&LeaseClaim) -> R) -> R {
        let number = self.lease.claim_number();
        {
            let claim = self.claim.read().expect("claim lock poisoned");
            if claim.number() == number {
                return f(&claim);
            }
        }
        let mut claim = self.claim.write().expect("claim lock poisoned");
        let current = self.lease.claim();
        if claim.number() != current.number() {
            *claim = current;
        }
        f(&claim)
    }
}

impl fmt::Debug for PgIdGenerator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PgIdGenerator")
            .field("lease", &self.lease)
            .field("epoch", &self.epoch())
            .finish_non_exhaustive()
    }
}

/// Builder for a [`PgIdGenerator`].
#[derive(Debug, Clone)]
pub struct PgIdGeneratorBuilder {
    lease: PgMachineIdLeaseBuilder,
}

impl PgIdGeneratorBuilder {
    /// Sets the schema holding the lease table (default [`DEFAULT_SCHEMA`]); see
    /// [`PgMachineIdLeaseBuilder::schema_name`].
    pub fn schema_name(mut self, name: &str) -> Result<PgIdGeneratorBuilder, PgLeaseError> {
        self.lease = self.lease.schema_name(name)?;
        Ok(self)
    }

    /// Opts into creating the schema, table, and seed rows if absent (default
    /// `false`); see [`PgMachineIdLeaseBuilder::auto_provision`].
    pub fn auto_provision(mut self, yes: bool) -> PgIdGeneratorBuilder {
        self.lease = self.lease.auto_provision(yes);
        self
    }

    /// Sets the epoch (default [`Epoch::DEFAULT`]).
    pub fn epoch(mut self, epoch: Epoch) -> PgIdGeneratorBuilder {
        self.lease = self.lease.epoch(epoch);
        self
    }

    /// Acquires the lease and builds the generator; see
    /// [`PgMachineIdLeaseBuilder::build`].
    pub async fn build(self) -> Result<PgIdGenerator, PgLeaseError> {
        let lease = self.lease.build().await?;
        let claim = RwLock::new(lease.claim());
        Ok(PgIdGenerator { lease, claim })
    }
}

// --- Errors -----------------------------------------------------------------

/// Error acquiring a [`PgMachineIdLease`] or [`PgIdGenerator`].
#[derive(Debug)]
#[non_exhaustive]
pub enum PgLeaseError {
    /// The database connection or a lease query failed.
    Database(sqlx::Error),
    /// Every machine ID in the table is currently leased.
    NoMachineIdAvailable,
    /// The lease table exists but has no machine-ID rows. Seed it with
    /// [`seeding_sql`](PgMachineIdLease::seeding_sql), or enable
    /// [`auto_provision`](PgMachineIdLeaseBuilder::auto_provision).
    TableNotSeeded,
    /// The configured schema name is not a valid SQL identifier.
    InvalidSchemaName(String),
    /// This host's clock could not be shown to agree with the database's
    /// within 5 s, so the claimed machine ID was released. Fix the clock (or
    /// the latency, if `rtt_ms` is several seconds).
    ClockSkew {
        /// Estimated host clock minus database clock, in milliseconds
        /// (positive: host ahead).
        offset_ms: i64,
        /// Round-trip time of the sample, in milliseconds.
        rtt_ms: i64,
    },
}

impl fmt::Display for PgLeaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PgLeaseError::Database(e) => write!(f, "machine-ID lease query failed: {e}"),
            PgLeaseError::NoMachineIdAvailable => {
                f.write_str("no machine ID available: every machine ID in the table is leased")
            }
            PgLeaseError::TableNotSeeded => f.write_str(
                "lease table exists but is not seeded; run seeding_sql() or enable auto_provision",
            ),
            PgLeaseError::InvalidSchemaName(name) => {
                write!(f, "invalid schema name `{name}`: not a SQL identifier")
            }
            PgLeaseError::ClockSkew { offset_ms, rtt_ms } => write!(
                f,
                "host clock is {offset_ms:+} ms off the database clock (round trip {rtt_ms} ms); \
                 they must agree within {MAX_CLOCK_SKEW_MS} ms"
            ),
        }
    }
}

impl std::error::Error for PgLeaseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            PgLeaseError::Database(e) => Some(e),
            PgLeaseError::NoMachineIdAvailable
            | PgLeaseError::TableNotSeeded
            | PgLeaseError::InvalidSchemaName(_)
            | PgLeaseError::ClockSkew { .. } => None,
        }
    }
}

impl From<sqlx::Error> for PgLeaseError {
    fn from(e: sqlx::Error) -> PgLeaseError {
        PgLeaseError::Database(e)
    }
}

/// Error from [`PgIdGenerator::generate`] / [`PgIdGenerator::generate_async`]
/// and [`PgMachineIdLease::confirm`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PgGenerateError {
    /// The 31-bit timestamp field has overflowed for this epoch (permanent).
    EpochExhausted,
    /// The machine-ID lease is not confirmed held; retry after re-acquisition.
    MachineIdLeaseLost,
    /// The lease is held, but this host's clock disagrees with the database's
    /// by more than 5 s. Generation resumes once a heartbeat finds them in
    /// agreement again.
    ClockSkew {
        /// Estimated host clock minus database clock, in milliseconds
        /// (positive: host ahead).
        offset_ms: i64,
        /// Round-trip time of the sample, in milliseconds.
        rtt_ms: i64,
    },
}

impl fmt::Display for PgGenerateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PgGenerateError::EpochExhausted => {
                f.write_str("timestamp field exhausted for this epoch")
            }
            PgGenerateError::MachineIdLeaseLost => {
                f.write_str("machine-ID lease not confirmed held; waiting for re-acquisition")
            }
            PgGenerateError::ClockSkew { offset_ms, rtt_ms } => write!(
                f,
                "host clock is {offset_ms:+} ms off the database clock (round trip {rtt_ms} ms); \
                 generation resumes once they agree within {MAX_CLOCK_SKEW_MS} ms"
            ),
        }
    }
}

impl std::error::Error for PgGenerateError {}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid_schema_names() {
        // `order` is a reserved word — valid because we quote the identifier.
        for name in ["public", "snowdrop", "s1", "_x", "order", "MySchema"] {
            assert!(validate_schema_name(name).is_ok(), "{name} should be valid");
        }
    }

    #[test]
    fn rejects_invalid_schema_names() {
        for name in [
            "",
            "1schema",         // starts with a digit
            "a.b",             // qualifier / dot no longer allowed
            "drop schema",     // space
            "schema;--",       // punctuation / injection attempt
            "reclaim\"; DROP", // embedded quote
            &"x".repeat(64),   // too long
        ] {
            assert!(
                matches!(
                    validate_schema_name(name),
                    Err(PgLeaseError::InvalidSchemaName(_))
                ),
                "{name:?} should be rejected"
            );
        }
    }

    #[test]
    fn qualified_name_is_quoted() {
        assert_eq!(
            qualified("public"),
            "\"public\".\"snowdrop_machine_id_leases\""
        );
        assert_eq!(
            qualified("MySchema"),
            "\"MySchema\".\"snowdrop_machine_id_leases\""
        );
    }

    #[test]
    fn claim_sql_is_a_cte_with_a_seeded_flag() {
        let claim = claim_sql(&qualified("public"));
        assert!(claim.contains("WITH candidate AS"));
        assert!(claim.contains("FOR UPDATE SKIP LOCKED"));
        assert!(claim.contains("ORDER BY machine_id ASC"));
        // Guards against out-of-range rows, so a claimed machine ID always fits `MachineId`.
        assert!(claim.contains("machine_id BETWEEN 0 AND 1023"));
        assert!(claim.contains("AS seeded"));
        assert!(claim.contains(FENCING));
        assert!(claim.contains("\"public\".\"snowdrop_machine_id_leases\""));
        // Writes and the sample use the statement's clock; only the candidate
        // predicate uses the transaction's (docs §4.2).
        assert!(claim.contains("SET claimed_at = clock_timestamp()"));
        assert!(claim.contains("reclaimable_after = clock_timestamp() + $1"));
        assert!(claim.contains("reclaimable_after <= NOW()"));
        assert_eq!(claim.matches("NOW()").count(), 1);
        assert!(claim.contains("AS issued_through_ms"));
        assert!(claim.contains(&format!("{DB_NOW_MS} AS db_now_ms")));
    }

    #[test]
    fn heartbeat_sql_is_fenced_and_samples_the_clock() {
        let hb = heartbeat_sql(&qualified("public"));
        assert!(hb.contains(&format!("{FENCING} = $3")));
        assert!(hb.contains("reclaimable_after = clock_timestamp() + $1"));
        assert!(hb.contains(&format!("RETURNING {DB_NOW_MS}")));
        assert!(!hb.contains("NOW()"));
        assert!(
            !hb.contains("issued_through_ms"),
            "heartbeats write no floor"
        );
    }

    #[test]
    fn release_sql_raises_the_floor_and_parks_far_future_ones() {
        let release = release_sql(&qualified("public"));
        assert!(release.contains(&format!("{FENCING} = $2")));
        assert!(release.contains("issued_through_ms = GREATEST(issued_through_ms, $3)"));
        assert!(release.contains("claimed_at = NULL"));
        assert!(release.contains("> (EXTRACT(EPOCH FROM NOW()) * 1000)::bigint + $4"));
        assert!(release.contains(
            "TIMESTAMPTZ 'epoch' + GREATEST(issued_through_ms, $3) * INTERVAL '1 millisecond'"
        ));
        assert!(release.contains("ELSE NULL"));
    }

    #[test]
    fn schema_ddl_creates_schema_only_when_not_public() {
        let public = schema_ddl("public");
        assert!(!public.contains("CREATE SCHEMA"));
        assert!(
            public.contains("CREATE TABLE IF NOT EXISTS \"public\".\"snowdrop_machine_id_leases\"")
        );

        let custom = schema_ddl("app");
        assert!(custom.contains("CREATE SCHEMA IF NOT EXISTS \"app\""));
        assert!(
            custom.contains("CREATE TABLE IF NOT EXISTS \"app\".\"snowdrop_machine_id_leases\"")
        );
    }

    #[test]
    fn ddl_includes_and_upgrades_the_floor_column() {
        assert!(LEASES_COLUMNS.contains("issued_through_ms BIGINT"));
        assert!(schema_ddl("app").ends_with(
            "ALTER TABLE \"app\".\"snowdrop_machine_id_leases\" \
             ADD COLUMN IF NOT EXISTS issued_through_ms BIGINT;"
        ));

        let provision = provision_sql("app");
        assert!(provision.contains("issued_through_ms BIGINT) WITH (fillfactor = 70)"));
        assert!(
            provision.contains("attrelid = '\"app\".\"snowdrop_machine_id_leases\"'::regclass")
        );
        assert!(provision.contains("attname = 'issued_through_ms' AND NOT attisdropped"));
        assert!(provision.contains(
            "ALTER TABLE \"app\".\"snowdrop_machine_id_leases\" \
             ADD COLUMN IF NOT EXISTS issued_through_ms BIGINT"
        ));
    }

    #[test]
    fn provision_sql_is_race_safe() {
        let custom = provision_sql("app");
        assert!(custom.contains("DO $$"));
        assert!(custom.contains("CREATE SCHEMA \"app\""));
        assert!(custom.contains("WHEN duplicate_schema OR unique_violation THEN NULL"));
        assert!(custom.contains("WHEN duplicate_table OR unique_violation THEN NULL"));
        // No seeding in the provisioning DDL — that's a separate statement.
        assert!(!custom.contains("INSERT INTO"));

        // `public` needs no schema creation.
        assert!(!provision_sql("public").contains("CREATE SCHEMA"));
    }

    #[test]
    fn seeding_ddl_is_idempotent() {
        let seed = seeding_ddl("public");
        assert!(seed.contains("generate_series(0, 1023)"));
        assert!(seed.contains("ON CONFLICT (machine_id) DO NOTHING"));
    }

    #[test]
    fn public_sql_helpers_use_the_default_schema() {
        // The `&'static str` getters must match the runtime builders exactly, so
        // the compile-time and runtime forms can't drift.
        assert_eq!(schema_ddl(DEFAULT_SCHEMA), PgMachineIdLease::schema_sql());
        assert_eq!(seeding_ddl(DEFAULT_SCHEMA), PgMachineIdLease::seeding_sql());
        assert_eq!(
            PgMachineIdLease::schema_sql_with_schema("app").unwrap(),
            schema_ddl("app")
        );
        assert_eq!(
            PgMachineIdLease::seeding_sql_with_schema("app").unwrap(),
            seeding_ddl("app")
        );
    }

    // --- Skew guard -----------------------------------------------------------

    const T: i64 = MAX_CLOCK_SKEW_MS;

    fn skew(offset_ms: i64, rtt_ms: i64) -> Skew {
        Skew { offset_ms, rtt_ms }
    }

    #[test]
    fn classify_verifies_only_what_the_bracket_proves() {
        let (t0, t1) = (1_000_000u64, 1_000_100u64);
        // Within tolerance at both ends of the bracket.
        assert_eq!(classify(t0, t1, 1_000_050), Sample::Verified);
        assert_eq!(classify(t0, t1, 1_000_100 - T), Sample::Verified);
        assert_eq!(classify(t0, t1, 1_000_000 + T), Sample::Verified);
        // Outside it whatever the latency.
        assert_eq!(
            classify(t0, t1, 1_000_000 - T - 1),
            Sample::Skewed(skew(T + 51, 100))
        );
        assert_eq!(
            classify(t0, t1, 1_000_100 + T + 1),
            Sample::Skewed(skew(-T - 51, 100))
        );
        // In between: the bracket is too wide to decide.
        assert_eq!(
            classify(t0, t1, 1_000_000 - T),
            Sample::Inconclusive(skew(T + 50, 100))
        );
        assert_eq!(
            classify(t0, t1, 1_000_000 + T + 1),
            Sample::Inconclusive(skew(-T + 49, 100))
        );
    }

    #[test]
    fn classify_a_slow_round_trip_is_inconclusive() {
        // A bracket wider than 2T can never verify, even with agreeing clocks.
        let (t0, t1) = (1_000_000u64, 1_000_000 + 2 * T as u64 + 2);
        let d = 1_000_000 + T + 1;
        assert_eq!(
            classify(t0, t1, d),
            Sample::Inconclusive(skew(0, 2 * T + 2))
        );
        // A wall clock stepped back inside the bracket proves nothing either.
        assert!(matches!(
            classify(1_000_100, 1_000_000, 1_000_050),
            Sample::Inconclusive(_)
        ));
    }

    #[test]
    fn claim_seed_takes_the_higher_floor() {
        let db_now = 2_000_000_000_000i64;
        let derived = (db_now - T - 1024) as u64;
        assert_eq!(claim_seed(None, db_now), Some(derived));
        // A negative column value is no floor.
        assert_eq!(claim_seed(Some(-1), db_now), Some(derived));
        assert_eq!(claim_seed(Some(5), db_now), Some(derived));
        assert_eq!(
            claim_seed(Some(db_now + 7), db_now),
            Some(db_now as u64 + 7)
        );
        assert_eq!(claim_seed(None, 10), None);
        assert_eq!(claim_seed(Some(3), 10), Some(3));
    }

    // --- Confirmation ---------------------------------------------------------

    /// A lease's shared state with one claim of machine ID 7, seeded at
    /// `seed_ms`, fresh for `valid_for` from now.
    fn shared_with_claim(seed_ms: Option<u64>, valid_for: Duration) -> LeaseShared {
        let base = Instant::now();
        let claimed = Claimed {
            machine_id: MachineId::new(7).unwrap(),
            fencing: 42,
            seed_ms,
            t0: Anchor::now(),
            sample: Sample::Verified,
        };
        let claim = ClaimState::new(next_claim_number(), &claimed, Epoch::DEFAULT, base, None);
        claim.record_expiry(claimed.t0, valid_for);
        LeaseShared {
            claim_number: AtomicU64::new(claim.number),
            claim: Mutex::new(Arc::new(claim)),
            skewed: AtomicBool::new(false),
            skew_offset_ms: AtomicI64::new(0),
            skew_rtt_ms: AtomicI64::new(0),
            epoch: Epoch::DEFAULT,
            base,
        }
    }

    /// An ID of machine ID `machine` in the window containing `unix_ms`.
    fn id_at(unix_ms: u64, machine: u16) -> Id {
        let window = (unix_ms - Epoch::DEFAULT.unix_ms()) >> 10;
        Id::from_parts(window as u32, MachineId::new(machine).unwrap(), 0).unwrap()
    }

    const LOST: Result<Id, PgGenerateError> = Err(PgGenerateError::MachineIdLeaseLost);

    #[test]
    fn confirm_accepts_and_raises_the_high_water_mark() {
        let now = unix_millis();
        let seed = now - 10_000;
        let shared = shared_with_claim(Some(seed), Duration::from_secs(45));
        let claim = shared.current();
        assert_eq!(claim.floor(), seed as i64);

        let id = id_at(now, 7);
        assert_eq!(shared.confirm(&claim, id), Ok(id));
        let window_end = id.window_start_ms(Epoch::DEFAULT) + 1023;
        assert_eq!(claim.floor(), window_end as i64);

        // An earlier window never lowers it.
        let older = id_at(now - 5_000, 7);
        assert_eq!(shared.confirm(&claim, older), Ok(older));
        assert_eq!(claim.floor(), window_end as i64);
    }

    #[test]
    fn claim_generator_ids_confirm() {
        let shared = shared_with_claim(Some(unix_millis() - 10_000), Duration::from_secs(45));
        let claim = LeaseClaim(shared.current());
        let generator = claim.generator();
        assert_eq!(generator.machine_id(), claim.machine_id());
        let id = generator.generate().unwrap();
        assert_eq!(shared.confirm(&claim.0, id), Ok(id));
    }

    #[test]
    fn confirm_rejects_a_superseded_claim() {
        let shared = shared_with_claim(None, Duration::from_secs(45));
        let claim = shared.current();
        shared
            .claim_number
            .store(next_claim_number(), Ordering::Release);
        assert_eq!(shared.confirm(&claim, id_at(unix_millis(), 7)), LOST);
    }

    #[test]
    fn confirm_rejects_another_leases_claim() {
        // Two leases holding the same machine ID, each with a fresh first claim.
        let a = shared_with_claim(None, Duration::from_secs(45));
        let b = shared_with_claim(None, Duration::from_secs(45));
        let a_claim = a.current();
        let b_claim = b.current();
        assert_ne!(a_claim.number, b_claim.number);
        let id = a_claim.generator.generate().unwrap();
        assert_eq!(b.confirm(&a_claim, id), LOST);
        assert_eq!(a.confirm(&a_claim, id), Ok(id));
        let id = b_claim.generator.generate().unwrap();
        assert_eq!(a.confirm(&b_claim, id), LOST);
    }

    #[test]
    fn confirm_rejects_a_lost_or_expired_lease() {
        let now = unix_millis();
        let shared = shared_with_claim(None, Duration::from_secs(45));
        let claim = shared.current();
        claim.lost.store(true, Ordering::Release);
        assert_eq!(shared.confirm(&claim, id_at(now, 7)), LOST);

        // Monotonic deadline passed.
        let shared = shared_with_claim(None, Duration::from_secs(45));
        let claim = shared.current();
        claim.mono_deadline_nanos.store(1, Ordering::Release);
        assert_eq!(shared.confirm(&claim, id_at(now, 7)), LOST);

        // Wall deadline passed.
        let shared = shared_with_claim(None, Duration::from_secs(45));
        let claim = shared.current();
        claim.wall_deadline_ms.store(now - 1, Ordering::Release);
        assert_eq!(shared.confirm(&claim, id_at(now - 60_000, 7)), LOST);

        // No deadline recorded (an unverified claim).
        let shared = shared_with_claim(None, Duration::from_secs(45));
        let claim = shared.current();
        claim.mono_deadline_nanos.store(0, Ordering::Release);
        claim.wall_deadline_ms.store(0, Ordering::Release);
        assert_eq!(shared.confirm(&claim, id_at(now, 7)), LOST);
    }

    #[test]
    fn confirm_reports_clock_skew_first() {
        let shared = shared_with_claim(None, Duration::from_secs(45));
        let claim = shared.current();
        shared.set_skew(Some(skew(-60_000, 3)));
        let skewed = Err(PgGenerateError::ClockSkew {
            offset_ms: -60_000,
            rtt_ms: 3,
        });
        assert_eq!(shared.confirm(&claim, id_at(unix_millis(), 7)), skewed);
        claim.lost.store(true, Ordering::Release);
        assert_eq!(shared.confirm(&claim, id_at(unix_millis(), 7)), skewed);

        shared.set_skew(None);
        assert_eq!(shared.confirm(&claim, id_at(unix_millis(), 7)), LOST);
    }

    #[test]
    fn confirm_rejects_a_window_ending_after_the_deadline() {
        let shared = shared_with_claim(None, Duration::from_secs(45));
        let claim = shared.current();
        let deadline = claim.wall_deadline_ms.load(Ordering::Acquire);

        // The window containing the deadline is rejected, the one before passes.
        assert_eq!(shared.confirm(&claim, id_at(deadline, 7)), LOST);
        let before = id_at(deadline - 1024, 7);
        assert!(before.window_start_ms(Epoch::DEFAULT) + 1024 <= deadline);
        assert_eq!(shared.confirm(&claim, before), Ok(before));
    }

    #[test]
    fn confirm_rejects_the_wrong_machine_id_or_a_window_not_after_the_seed() {
        let now = unix_millis();
        let shared = shared_with_claim(Some(now), Duration::from_secs(45));
        let claim = shared.current();
        // Another machine ID, in a window after the seed's.
        assert_eq!(shared.confirm(&claim, id_at(now + 2048, 8)), LOST);
        // The seed's own window, as an unseeded generator would stamp now.
        assert_eq!(shared.confirm(&claim, id_at(now, 7)), LOST);
        assert_eq!(
            claim.floor(),
            now as i64,
            "failed IDs never raise the floor"
        );
        // The next window passes.
        let next = id_at(now + 1024, 7);
        assert_eq!(shared.confirm(&claim, next), Ok(next));
    }

    // --- The claim's generator ---------------------------------------------------

    #[test]
    fn handles_to_one_claim_share_its_generator() {
        let shared = shared_with_claim(Some(unix_millis() - 10_000), Duration::from_secs(45));
        let a = LeaseClaim(shared.current());
        let b = LeaseClaim(shared.current());
        let c = a.clone();
        assert!(std::ptr::eq(a.generator(), b.generator()));
        assert!(std::ptr::eq(a.generator(), c.generator()));

        let mut ids = std::collections::HashSet::new();
        for _ in 0..1000 {
            for handle in [&a, &b, &c] {
                let id = handle.generator().generate().unwrap();
                assert!(ids.insert(id), "two handles issued the same ID");
                assert_eq!(shared.confirm(&handle.0, id), Ok(id));
            }
        }
    }

    fn claim_of(
        number: u64,
        machine: u16,
        seed_ms: Option<u64>,
        previous: Option<&ClaimState>,
    ) -> ClaimState {
        let claimed = Claimed {
            machine_id: MachineId::new(machine).unwrap(),
            fencing: 1,
            seed_ms,
            t0: Anchor::now(),
            sample: Sample::Verified,
        };
        ClaimState::new(number, &claimed, Epoch::DEFAULT, Instant::now(), previous)
    }

    #[test]
    fn a_same_machine_id_reclaim_seeds_only_its_generator_above_the_predecessor() {
        let seed = unix_millis() - 60_000;
        let first = claim_of(1, 3, Some(seed), None);
        first.generator.generate().unwrap();
        let issued_through = first.generator.issued_through().unwrap();
        assert!(issued_through > seed);

        // The new claim's generator starts above what the predecessor's
        // generator stamped…
        let next = claim_of(2, 3, Some(seed), Some(&first));
        assert_eq!(next.generator.issued_through(), Some(issued_through));
        let id = next.generator.generate().unwrap();
        assert!(id.window_start_ms(Epoch::DEFAULT) > issued_through);

        // …but the claim keeps its database-derived seed, which confirmation
        // and the release floor use (nothing has been confirmed).
        assert_eq!(next.seed_ms, Some(seed));
        assert_eq!(next.floor(), seed as i64);
        assert_eq!(LeaseClaim(Arc::new(next)).issued_through(), Some(seed));

        // A higher seed of the claim's own wins.
        let higher = issued_through + 5 * 1024;
        let next = claim_of(3, 3, Some(higher), Some(&first));
        assert_eq!(
            next.generator.issued_through(),
            claim_of(3, 3, Some(higher), None)
                .generator
                .issued_through()
        );
    }

    #[test]
    fn a_reclaim_of_another_machine_id_uses_only_its_seed() {
        let first = claim_of(1, 3, None, None);
        first.generator.generate().unwrap();
        let next = claim_of(2, 4, None, Some(&first));
        assert_eq!(next.generator.machine_id(), MachineId::new(4).unwrap());
        assert_eq!(next.generator.issued_through(), None);
    }

    // --- PgIdGenerator -----------------------------------------------------------

    /// A `PgIdGenerator` over `shared` with no background task, so it needs no
    /// database.
    fn generator_over(shared: Arc<LeaseShared>) -> PgIdGenerator {
        let lease = PgMachineIdLease {
            shared,
            table: qualified(DEFAULT_SCHEMA),
            _release_on_drop: oneshot::channel().0,
        };
        let claim = RwLock::new(lease.claim());
        PgIdGenerator { lease, claim }
    }

    /// A claim published while `generate()` is under way can fail the call's
    /// attempt on the superseded claim; the call then retries on the new claim
    /// and succeeds. After each claim the publisher waits for a call to
    /// complete, so no call sees more than one claim change, and every call
    /// succeeds.
    #[test]
    fn pg_id_generator_retries_when_the_claim_changes_mid_call() {
        use std::collections::HashSet;
        use std::sync::atomic::fence;

        const CLAIMS: u16 = 5_000;
        let valid_for = Duration::from_secs(60 * 60);
        let shared = Arc::new(shared_with_claim(None, valid_for));
        let generator = generator_over(Arc::clone(&shared));
        let calls = AtomicU64::new(0);
        let stop = AtomicBool::new(false);

        let (errors, machine_ids, stalled) = std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let mut errors = Vec::new();
                let mut machine_ids = HashSet::new();
                while !stop.load(Ordering::Acquire) {
                    match generator.generate() {
                        Ok(id) => {
                            machine_ids.insert(id.machine_id().get());
                        }
                        Err(e) => errors.push(e),
                    }
                    calls.fetch_add(1, Ordering::Release);
                    // Pairs with the publisher's fence: a call that starts
                    // after the publisher read the counter sees every claim
                    // published before that read.
                    fence(Ordering::SeqCst);
                }
                (errors, machine_ids)
            });

            // Fresh, unseeded claims, each of a different machine ID from the
            // one before (the first claim has machine ID 7), so no call waits
            // for a window.
            let stalled = (0..CLAIMS).any(|i| {
                let claim = claim_of(next_claim_number(), 1 + i % 3, None, None);
                claim.record_expiry(Anchor::now(), valid_for);
                shared.publish(claim);
                fence(Ordering::SeqCst);
                // Any call under way at the publish has completed once the
                // counter passes this reading.
                let seen = calls.load(Ordering::Acquire);
                let deadline = Instant::now() + Duration::from_secs(30);
                while calls.load(Ordering::Acquire) <= seen {
                    if Instant::now() >= deadline {
                        return true;
                    }
                    std::thread::yield_now();
                }
                false
            });
            stop.store(true, Ordering::Release);
            let (errors, machine_ids) = worker.join().unwrap();
            (errors, machine_ids, stalled)
        });

        assert!(!stalled, "the generator thread stopped completing calls");
        assert!(
            errors.is_empty(),
            "{} of {} calls failed across {CLAIMS} claim changes, first: {:?}",
            errors.len(),
            calls.load(Ordering::Acquire),
            errors[0]
        );
        assert!(
            machine_ids.len() > 1,
            "IDs were issued under machine IDs {machine_ids:?} only"
        );
    }
}
