//! Integration tests for Postgres lease-table machine-ID assignment.
//!
//! Require a live Postgres: set `SNOWDROP_TEST_PG_URL` (e.g.
//! `postgres://postgres:postgres@localhost:5432/postgres`); tests skip silently
//! when it is unset. The table name is fixed, so each test isolates itself in a
//! distinct schema and drops it on entry.

use std::collections::HashSet;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use snowdrop_id::{Epoch, Id, IdGenerator, MachineId};
use snowdrop_id_postgres::{PgGenerateError, PgIdGenerator, PgLeaseError, PgMachineIdLease};
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

async fn pool() -> Option<PgPool> {
    match std::env::var("SNOWDROP_TEST_PG_URL") {
        Ok(url) => Some(PgPool::connect(&url).await.expect("connect failed")),
        Err(_) => {
            eprintln!("skipping: SNOWDROP_TEST_PG_URL not set");
            None
        }
    }
}

/// The quoted, qualified lease-table reference for a schema (mirrors the crate's
/// private helper) — for direct SQL in tests.
fn qualified(schema: &str) -> String {
    format!("\"{schema}\".\"snowdrop_machine_id_leases\"")
}

/// Cold-start a test's schema: drop it (and its table) if a prior run left it.
async fn drop_schema(pool: &PgPool, schema: &str) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"
    )))
    .execute(pool)
    .await
    .expect("drop schema failed");
}

/// Creates and seeds the lease table through the published migration SQL.
async fn provision(pool: &PgPool, schema: &str) {
    let ddl = PgMachineIdLease::schema_sql_with_schema(schema).unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(ddl))
        .execute(pool)
        .await
        .unwrap();
    let seed = PgMachineIdLease::seeding_sql_with_schema(schema).unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(seed))
        .execute(pool)
        .await
        .unwrap();
}

async fn lease(pool: &PgPool, schema: &str) -> PgMachineIdLease {
    PgMachineIdLease::builder(pool.clone())
        .schema_name(schema)
        .unwrap()
        .build()
        .await
        .unwrap()
}

async fn generator(pool: &PgPool, schema: &str) -> PgIdGenerator {
    PgIdGenerator::builder(pool.clone())
        .schema_name(schema)
        .unwrap()
        .build()
        .await
        .unwrap()
}

/// The database clock, as Unix milliseconds.
async fn db_now_ms(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// A lease row as the tests inspect it.
#[derive(Debug, PartialEq, Eq)]
struct Row {
    claimed: bool,
    /// `reclaimable_after` as Unix ms.
    reclaimable_after_ms: Option<i64>,
    floor: Option<i64>,
}

async fn row(pool: &PgPool, schema: &str, machine_id: i16) -> Row {
    let (claimed, reclaimable_after_ms, floor) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT claimed_at IS NOT NULL, \
                (EXTRACT(EPOCH FROM reclaimable_after) * 1000)::bigint, \
                issued_through_ms \
         FROM {} WHERE machine_id = $1",
        qualified(schema)
    )))
    .bind(machine_id)
    .fetch_one(pool)
    .await
    .unwrap();
    Row {
        claimed,
        reclaimable_after_ms,
        floor,
    }
}

async fn set_floor(pool: &PgPool, schema: &str, machine_id: i16, floor: i64) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET issued_through_ms = $2 WHERE machine_id = $1",
        qualified(schema)
    )))
    .bind(machine_id)
    .bind(floor)
    .execute(pool)
    .await
    .unwrap();
}

/// Polls until the release from a dropped lease has landed.
async fn wait_released(pool: &PgPool, schema: &str, machine_id: i16) -> Row {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let row = row(pool, schema, machine_id).await;
        if !row.claimed {
            return row;
        }
        assert!(
            Instant::now() < deadline,
            "machine ID {machine_id} never released"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Polls until machine ID `machine_id`'s `reclaimable_after` differs from
/// `before` (Unix ms), as a committed heartbeat leaves it, and returns the new
/// value.
async fn wait_renewed(
    pool: &PgPool,
    schema: &str,
    machine_id: i16,
    before: i64,
    within: Duration,
) -> i64 {
    let deadline = Instant::now() + within;
    loop {
        if let Some(after) = row(pool, schema, machine_id).await.reclaimable_after_ms
            && after != before
        {
            return after;
        }
        assert!(
            Instant::now() < deadline,
            "machine ID {machine_id}'s row was never renewed"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The earliest a fresh claim's lease reports itself poisoned, measured from
/// just before `build()`. The 45 s bootloop deadline counts from the claim's
/// `t0` in whole milliseconds, so it can pass a millisecond before 45 s.
const BOOTLOOP_POISON_EARLIEST: Duration = Duration::from_millis(44_990);

/// The last Unix millisecond of `id`'s timestamp window.
fn window_end(id: Id) -> i64 {
    (id.window_start_ms(Epoch::DEFAULT) + 1023) as i64
}

/// Sleeps until just after the next timestamp window starts on this host's
/// clock, so what follows has most of a window to land in.
async fn align_to_window_start() {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let into_window = (now - Epoch::DEFAULT.unix_ms()) % 1024;
    tokio::time::sleep(Duration::from_millis(1024 - into_window + 5)).await;
}

// --- A database clock that is wrong for one pool only. ----------------------
//
// The lease SQL calls `clock_timestamp()` and `NOW()` unqualified, so a pool
// whose `search_path` puts a schema defining its own versions ahead of
// `pg_catalog` sees a shifted (and optionally slow) database clock.

/// Installs a controllable clock in `schema`: `offset_ms` is added to every
/// reading, and each `clock_timestamp()` call first sleeps `sleep_s`.
async fn install_clock(pool: &PgPool, schema: &str) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE \"{schema}\".test_clock (offset_ms BIGINT NOT NULL, sleep_s FLOAT8 NOT NULL); \
         INSERT INTO \"{schema}\".test_clock VALUES (0, 0); \
         CREATE FUNCTION \"{schema}\".clock_timestamp() RETURNS timestamptz \
         LANGUAGE plpgsql VOLATILE AS $$ \
         DECLARE c \"{schema}\".test_clock; \
         BEGIN \
             SELECT * INTO c FROM \"{schema}\".test_clock; \
             PERFORM pg_catalog.pg_sleep(c.sleep_s); \
             RETURN pg_catalog.clock_timestamp() + c.offset_ms * INTERVAL '1 millisecond'; \
         END $$; \
         CREATE FUNCTION \"{schema}\".now() RETURNS timestamptz \
         LANGUAGE sql STABLE AS $$ \
             SELECT pg_catalog.now() + offset_ms * INTERVAL '1 millisecond' \
             FROM \"{schema}\".test_clock \
         $$;"
    )))
    .execute(pool)
    .await
    .unwrap();
}

async fn set_clock(pool: &PgPool, schema: &str, offset_ms: i64, sleep_s: f64) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{schema}\".test_clock SET offset_ms = $1, sleep_s = $2"
    )))
    .bind(offset_ms)
    .bind(sleep_s)
    .execute(pool)
    .await
    .unwrap();
}

/// A pool that resolves `clock_timestamp()` and `NOW()` to `schema`'s clock.
async fn clock_pool(schema: &str) -> PgPool {
    let url = std::env::var("SNOWDROP_TEST_PG_URL").unwrap();
    let options: PgConnectOptions = url.parse().unwrap();
    let options = options.options([("search_path", format!("\"{schema}\",pg_catalog"))]);
    PgPoolOptions::new().connect_with(options).await.unwrap()
}

// --- A lease table whose commits fail. ---------------------------------------
//
// A deferred constraint trigger runs at `COMMIT`, so an `UPDATE` of the lease
// table succeeds and returns its rows, and then the transaction's `COMMIT`
// fails and rolls it back.

/// Makes every transaction that updates `schema`'s lease table fail at
/// `COMMIT`, counting the refusals in a sequence, which no rollback undoes.
async fn refuse_commits(pool: &PgPool, schema: &str) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE SEQUENCE \"{schema}\".refused_commits; \
         CREATE FUNCTION \"{schema}\".refuse_commit() RETURNS trigger \
         LANGUAGE plpgsql AS $$ \
         BEGIN \
             PERFORM pg_catalog.nextval('\"{schema}\".refused_commits'); \
             RAISE EXCEPTION 'commit refused by the test trigger'; \
         END $$; \
         CREATE CONSTRAINT TRIGGER refuse_commit AFTER UPDATE ON {table} \
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW \
         EXECUTE FUNCTION \"{schema}\".refuse_commit();",
        table = qualified(schema)
    )))
    .execute(pool)
    .await
    .unwrap();
}

/// Lets transactions that update `schema`'s lease table commit again.
async fn allow_commits(pool: &PgPool, schema: &str) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP TRIGGER refuse_commit ON {}",
        qualified(schema)
    )))
    .execute(pool)
    .await
    .unwrap();
}

/// How many commits [`refuse_commits`] has refused in `schema`.
async fn refused_commits(pool: &PgPool, schema: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT CASE WHEN is_called THEN last_value ELSE 0 END \
         FROM \"{schema}\".refused_commits"
    )))
    .fetch_one(pool)
    .await
    .unwrap()
}

// --- Leasing ----------------------------------------------------------------

/// A released machine ID is reusable at once, and its next holder inherits the
/// releaser's floor.
#[tokio::test]
async fn leases_lowest_free_and_releases_on_drop() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_release";
    drop_schema(&pool, schema).await;

    let a = PgIdGenerator::builder(pool.clone())
        .schema_name(schema)
        .unwrap()
        .auto_provision(true)
        .build()
        .await
        .unwrap();
    let b = lease(&pool, schema).await;
    assert_eq!(a.machine_id().get(), 0);
    assert_eq!(b.machine_id().get(), 1);
    assert!(!a.is_poisoned());
    let last = a.generate_async().await.unwrap();

    // Dropping best-effort releases the row, carrying the end of the last
    // window `a` issued in as the floor, and leaves it claimable at once.
    drop(a);
    let released = wait_released(&pool, schema, 0).await;
    assert_eq!(released.floor, Some(window_end(last)));
    assert_eq!(released.reclaimable_after_ms, None);

    let c = lease(&pool, schema).await;
    assert_eq!(c.machine_id().get(), 0);
    let seed = c.claim().issued_through().unwrap();
    assert!(
        seed as i64 >= window_end(last),
        "successor must inherit the floor"
    );
}

/// A machine ID released and re-claimed within one window must not let the new
/// holder repeat the first holder's IDs (docs §6.5).
#[tokio::test]
async fn release_then_reclaim_never_repeats_ids() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_handoff";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;

    let a = generator(&pool, schema).await;
    align_to_window_start().await;
    let mut a_ids = Vec::new();
    for _ in 0..5 {
        a_ids.push(a.generate().unwrap());
    }
    drop(a);
    let released = wait_released(&pool, schema, 0).await;
    let last_a = *a_ids.last().unwrap();
    assert_eq!(released.floor, Some(window_end(last_a)));

    let b = generator(&pool, schema).await;
    assert_eq!(b.machine_id().get(), 0, "the released machine ID is reused");
    assert!(b.lease().claim().issued_through().unwrap() as i64 >= window_end(last_a));
    let mut b_ids = Vec::new();
    for _ in 0..5 {
        b_ids.push(b.generate_async().await.unwrap());
    }

    let max_a_window = a_ids.iter().map(|id| id.timestamp()).max().unwrap();
    for id in &b_ids {
        assert_eq!(id.machine_id().get(), 0);
        assert!(
            id.timestamp() > max_a_window,
            "B issued in window {} but A issued through window {max_a_window}",
            id.timestamp()
        );
    }
    let all: HashSet<Id> = a_ids.iter().chain(&b_ids).copied().collect();
    assert_eq!(all.len(), 10, "no ID may repeat across the handoff");
}

/// A claim that issues nothing releases its seed, which never lowers the floor;
/// a stale floor is raised to the database-derived seed.
#[tokio::test]
async fn claim_and_release_without_issuing_keeps_the_floor() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_monotonic";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;

    // A floor slightly ahead of the database clock (but within the skew
    // tolerance, so the release does not park it).
    let floor = db_now_ms(&pool).await + 3_000;
    set_floor(&pool, schema, 0, floor).await;
    let l = lease(&pool, schema).await;
    assert_eq!(l.machine_id().get(), 0);
    assert_eq!(l.claim().issued_through(), Some(floor as u64));
    drop(l);
    let released = wait_released(&pool, schema, 0).await;
    assert_eq!(released.floor, Some(floor));
    assert_eq!(released.reclaimable_after_ms, None);

    // A floor far in the past is raised to the claim's seed.
    set_floor(&pool, schema, 0, 1).await;
    let before = db_now_ms(&pool).await;
    let l = lease(&pool, schema).await;
    let seed = l.claim().issued_through().unwrap() as i64;
    assert!(seed >= before - 5_000 - 1024);
    drop(l);
    assert_eq!(wait_released(&pool, schema, 0).await.floor, Some(seed));
}

/// The bare-lease flow: generator from the claim, every ID confirmed, and the
/// release floor is exactly the last confirmed window.
#[tokio::test]
async fn bare_lease_confirms_claim_generator_ids() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_bare";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;

    let lease = lease(&pool, schema).await;
    let claim = lease.claim();
    assert_eq!(claim.number(), lease.claim_number());
    assert_eq!(claim.machine_id(), lease.machine_id());
    assert!(claim.issued_through().is_some());

    let generator = claim.generator();
    let mut last = None;
    for _ in 0..3 {
        let id = lease
            .confirm(&claim, generator.generate().unwrap())
            .unwrap();
        assert_eq!(id.machine_id(), claim.machine_id());
        last = Some(id);
    }
    drop(lease);
    let released = wait_released(&pool, schema, 0).await;
    assert_eq!(released.floor, Some(window_end(last.unwrap())));
}

/// A `PgIdGenerator` issues from its lease's claim generator, so bare callers
/// of the same lease never repeat its IDs.
#[tokio::test]
async fn pg_id_generator_and_bare_callers_share_the_claim_generator() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_shared_generator";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;

    let generator = generator(&pool, schema).await;
    let lease = generator.lease();
    align_to_window_start().await;
    let mut ids = HashSet::new();
    for _ in 0..500 {
        assert!(ids.insert(generator.generate().unwrap()), "an ID repeated");
        let claim = lease.claim();
        let id = lease
            .confirm(&claim, claim.generator().generate().unwrap())
            .unwrap();
        assert!(ids.insert(id), "an ID repeated");
    }
}

/// A claim kept from a dropped lease is not a claim of another lease, even one
/// holding the same machine ID: confirmation rejects it.
#[tokio::test]
async fn confirm_rejects_a_claim_from_another_lease() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_foreign_claim";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;

    let a = lease(&pool, schema).await;
    let stale = a.claim();
    drop(a);
    wait_released(&pool, schema, 0).await;
    let b = lease(&pool, schema).await;
    assert_eq!(b.machine_id(), stale.machine_id());

    let claim = b.claim();
    for _ in 0..100 {
        b.confirm(&claim, claim.generator().generate().unwrap())
            .unwrap();
        assert_eq!(
            b.confirm(&stale, stale.generator().generate().unwrap()),
            Err(PgGenerateError::MachineIdLeaseLost)
        );
    }
}

/// A re-claim of the same machine ID seeds its generator above what the
/// previous claim's generator stamped, while the claim's own seed stays the
/// database-derived one.
#[tokio::test]
async fn same_machine_id_reclaim_seeds_its_generator_above_the_previous_one() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_reclaim_seed";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;

    let lease = lease(&pool, schema).await;
    let first = lease.claim();
    assert_eq!(first.machine_id().get(), 0);

    // Make the row look stolen and released, floor untouched: the first
    // heartbeat (20 s after the claim) finds the token gone and re-claims
    // machine ID 0.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET claimed_at = NULL, reclaimable_after = NULL WHERE machine_id = 0",
        qualified(schema)
    )))
    .execute(&pool)
    .await
    .unwrap();

    // Keep issuing under the first claim until it is replaced. The test runs
    // on one thread with the lease task, so nothing is stamped between the
    // re-claim reading the first generator and publishing the new claim.
    let mut issued = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(40);
    while lease.claim_number() == first.number() {
        // Fails once the heartbeat has found the steal; the ID is discarded.
        if let Ok(id) = lease.confirm(&first, first.generator().generate().unwrap()) {
            issued.push(id);
        }
        assert!(Instant::now() < deadline, "steal never detected");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let first_through = first.generator().issued_through().unwrap();

    let next = lease.claim();
    assert_eq!(next.machine_id().get(), 0);
    assert!(next.generator().issued_through().unwrap() >= first_through);
    assert!(
        next.issued_through().unwrap() < first_through,
        "the claim's own seed is the database-derived one"
    );
    let id = lease
        .confirm(&next, next.generator().generate().unwrap())
        .unwrap();
    let last_window = issued.iter().map(|id| id.timestamp()).max().unwrap();
    assert!(id.timestamp() > last_window);
}

/// Callers that take the claim per request share its one generator, so IDs
/// issued concurrently under one claim never repeat.
#[tokio::test]
async fn per_request_claims_never_repeat_ids() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_per_request";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;

    let lease = lease(&pool, schema).await;
    align_to_window_start().await;
    let ids: Vec<Id> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    (0..500)
                        .map(|_| {
                            let claim = lease.claim();
                            lease
                                .confirm(&claim, claim.generator().generate().unwrap())
                                .unwrap()
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        threads
            .into_iter()
            .flat_map(|thread| thread.join().unwrap())
            .collect()
    });
    let distinct: HashSet<Id> = ids.iter().copied().collect();
    assert_eq!(distinct.len(), ids.len(), "an ID repeated under one claim");
}

/// Confirmation rejects IDs from a generator built without the claim's seed or
/// for another machine ID, and a rejected ID never reaches the floor.
#[tokio::test]
async fn confirm_rejects_unseeded_or_wrong_machine_generators() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_confirm";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;

    // Row 0 carries a floor a little ahead of the clock, as after a handoff.
    let floor = db_now_ms(&pool).await + 2_500;
    set_floor(&pool, schema, 0, floor).await;
    let a = lease(&pool, schema).await;
    let a_claim = a.claim();
    assert_eq!(a_claim.machine_id().get(), 0);
    let unseeded = IdGenerator::builder(a_claim.machine_id()).build();
    assert_eq!(
        a.confirm(&a_claim, unseeded.generate().unwrap()),
        Err(PgGenerateError::MachineIdLeaseLost)
    );

    let b = lease(&pool, schema).await;
    let b_claim = b.claim();
    assert_eq!(b_claim.machine_id().get(), 1);
    let wrong_machine = IdGenerator::builder(MachineId::new(5).unwrap())
        .issued_through(b_claim.issued_through().unwrap())
        .build();
    assert_eq!(
        b.confirm(&b_claim, wrong_machine.generate().unwrap()),
        Err(PgGenerateError::MachineIdLeaseLost)
    );
    // The claim's own generator passes.
    let id = b_claim.generator().generate().unwrap();
    assert_eq!(b.confirm(&b_claim, id), Ok(id));

    drop(a);
    assert_eq!(wait_released(&pool, schema, 0).await.floor, Some(floor));
}

/// Release parks a floor more than the skew tolerance ahead of the database
/// clock until the database clock reaches it.
#[tokio::test]
async fn release_parks_a_far_future_floor() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_park";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;

    let floor = db_now_ms(&pool).await + 3_600_000;
    set_floor(&pool, schema, 0, floor).await;
    let l = lease(&pool, schema).await;
    assert_eq!(l.machine_id().get(), 0);
    assert_eq!(l.claim().issued_through(), Some(floor as u64));
    drop(l);

    let released = wait_released(&pool, schema, 0).await;
    assert_eq!(released.floor, Some(floor));
    assert_eq!(released.reclaimable_after_ms, Some(floor));
    // Parked, so the next claimer skips it.
    assert_eq!(lease(&pool, schema).await.machine_id().get(), 1);
}

// --- Provisioning ---------------------------------------------------------------

#[tokio::test]
async fn all_ids_held_errors() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_exhausted";
    drop_schema(&pool, schema).await;

    // Provision via the published DDL/seed, then mark every row held far into the
    // future without acquiring any lease.
    provision(&pool, schema).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET claimed_at = NOW(), reclaimable_after = NOW() + INTERVAL '1 hour'",
        qualified(schema)
    )))
    .execute(&pool)
    .await
    .unwrap();

    match PgMachineIdLease::builder(pool.clone())
        .schema_name(schema)
        .unwrap()
        .build()
        .await
    {
        Err(PgLeaseError::NoMachineIdAvailable) => {}
        other => panic!("expected NoMachineIdAvailable, got {other:?}"),
    }
}

/// A table that doesn't exist (schema absent) with the default builder is a
/// clean database error, not a panic.
#[tokio::test]
async fn missing_table_without_provision_errors() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_absent";
    drop_schema(&pool, schema).await;

    let result = PgMachineIdLease::builder(pool)
        .schema_name(schema)
        .unwrap()
        .build() // auto_provision defaults to false
        .await;
    assert!(
        matches!(result, Err(PgLeaseError::Database(_))),
        "expected a database error for the missing table, got {result:?}"
    );
}

/// A provisioned-but-unseeded table reports `TableNotSeeded`, distinct from
/// `NoMachineIdAvailable`; seeding then makes it work.
#[tokio::test]
async fn unseeded_table_is_distinguished_from_exhausted() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_unseeded";
    drop_schema(&pool, schema).await;

    // Create the schema + table but do NOT seed it.
    let ddl = PgMachineIdLease::schema_sql_with_schema(schema).unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(ddl))
        .execute(&pool)
        .await
        .unwrap();

    match PgMachineIdLease::builder(pool.clone())
        .schema_name(schema)
        .unwrap()
        .build()
        .await
    {
        Err(PgLeaseError::TableNotSeeded) => {}
        other => panic!("expected TableNotSeeded, got {other:?}"),
    }

    // Seed it, and acquisition succeeds.
    let seed = PgMachineIdLease::seeding_sql_with_schema(schema).unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(seed))
        .execute(&pool)
        .await
        .unwrap();
    let lease = PgMachineIdLease::builder(pool)
        .schema_name(schema)
        .unwrap()
        .build()
        .await
        .unwrap();
    assert_eq!(lease.machine_id().get(), 0);
}

/// `auto_provision(true)` on a custom schema creates the schema and table and
/// seeds all 1024 rows.
#[tokio::test]
async fn auto_provision_creates_and_seeds() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_provision";
    drop_schema(&pool, schema).await;

    let lease = PgMachineIdLease::builder(pool.clone())
        .schema_name(schema)
        .unwrap()
        .auto_provision(true)
        .build()
        .await
        .unwrap();
    assert_eq!(lease.machine_id().get(), 0);

    let rows: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {}",
        qualified(schema)
    )))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(rows, 1024);
}

/// Concurrent `auto_provision(true)` from a cold start must be race-safe: one
/// creator wins, the rest tolerate the race, all get distinct machine IDs.
#[tokio::test]
async fn concurrent_auto_provision_is_race_safe() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_race";
    drop_schema(&pool, schema).await;

    let mut handles = Vec::new();
    for _ in 0..12 {
        let pool = pool.clone();
        handles.push(tokio::spawn(async move {
            PgMachineIdLease::builder(pool)
                .schema_name("snowdrop_test_race")
                .unwrap()
                .auto_provision(true)
                .build()
                .await
        }));
    }

    let mut leases = Vec::new();
    for h in handles {
        leases.push(
            h.await
                .unwrap()
                .expect("concurrent auto-provision should not race-fail"),
        );
    }
    // Hold every lease alive while checking, so no ID is released and reused.
    let ids: HashSet<u16> = leases.iter().map(|l| l.machine_id().get()).collect();
    assert_eq!(
        ids.len(),
        12,
        "concurrent leases must get distinct machine IDs"
    );
}

/// Creates a seeded lease table without the floor column, the shape an
/// upgrade starts from.
async fn create_pre_floor_table(pool: &PgPool, schema: &str) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE SCHEMA \"{schema}\"; \
         CREATE TABLE {table} (machine_id SMALLINT PRIMARY KEY, \
             claimed_at TIMESTAMPTZ, reclaimable_after TIMESTAMPTZ) WITH (fillfactor = 70); \
         INSERT INTO {table} (machine_id) SELECT generate_series(0, 1023);",
        table = qualified(schema)
    )))
    .execute(pool)
    .await
    .unwrap();
}

async fn has_floor_column(pool: &PgPool, schema: &str) -> bool {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns \
         WHERE table_schema = $1 AND table_name = 'snowdrop_machine_id_leases' \
           AND column_name = 'issued_through_ms')",
    )
    .bind(schema)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// A table without the floor column is upgraded by concurrent
/// `auto_provision(true)` boots and by re-running `schema_sql()`.
#[tokio::test]
async fn upgrades_a_pre_floor_table() {
    let Some(pool) = pool().await else { return };

    let schema = "snowdrop_test_upgrade_auto";
    drop_schema(&pool, schema).await;
    create_pre_floor_table(&pool, schema).await;
    assert!(!has_floor_column(&pool, schema).await);
    let mut handles = Vec::new();
    for _ in 0..6 {
        let pool = pool.clone();
        handles.push(tokio::spawn(async move {
            PgIdGenerator::builder(pool)
                .schema_name("snowdrop_test_upgrade_auto")
                .unwrap()
                .auto_provision(true)
                .build()
                .await
        }));
    }
    let mut generators = Vec::new();
    for h in handles {
        generators.push(h.await.unwrap().expect("concurrent upgrade should succeed"));
    }
    assert!(has_floor_column(&pool, schema).await);
    let ids: HashSet<u16> = generators.iter().map(|g| g.machine_id().get()).collect();
    assert_eq!(ids.len(), 6);
    let id = generators[0].generate_async().await.unwrap();
    let machine_id = id.machine_id().get() as i16;
    drop(generators);
    assert_eq!(
        wait_released(&pool, schema, machine_id).await.floor,
        Some(window_end(id))
    );

    let schema = "snowdrop_test_upgrade_sql";
    drop_schema(&pool, schema).await;
    create_pre_floor_table(&pool, schema).await;
    provision(&pool, schema).await; // re-runs schema_sql + seeding_sql
    assert!(has_floor_column(&pool, schema).await);
    let g = generator(&pool, schema).await;
    let id = g.generate_async().await.unwrap();
    drop(g);
    assert_eq!(
        wait_released(&pool, schema, 0).await.floor,
        Some(window_end(id))
    );
}

/// A reserved-word schema name works, because the identifier is quoted.
#[tokio::test]
async fn reserved_word_schema_name_works() {
    let Some(pool) = pool().await else { return };
    let schema = "order"; // SQL reserved word
    drop_schema(&pool, schema).await;

    let lease = PgMachineIdLease::builder(pool)
        .schema_name(schema)
        .unwrap()
        .auto_provision(true)
        .build()
        .await
        .unwrap();
    assert_eq!(lease.machine_id().get(), 0);
    drop(lease);
}

#[tokio::test]
async fn generator_stamps_leased_machine_id() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_generate";
    drop_schema(&pool, schema).await;

    let generator = PgIdGenerator::builder(pool)
        .schema_name(schema)
        .unwrap()
        .auto_provision(true)
        .build()
        .await
        .unwrap();
    let machine_id = generator.machine_id().get();
    assert!(!generator.is_poisoned());

    let a = generator.generate().unwrap();
    let b = generator.generate_async().await.unwrap();
    assert!(b > a, "IDs from one generator must be strictly increasing");
    assert_eq!(a.machine_id().get(), machine_id);
    assert_eq!(b.machine_id().get(), machine_id);
}

/// A row whose fencing token was rotated out from under a live lease (as a steal
/// would do) must be detected on the next heartbeat, poisoning the lease at
/// once and driving a re-claim onto a fresh machine ID, which the generator
/// follows.
#[tokio::test]
async fn detects_stolen_lease_and_reacquires() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_stolen";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;

    let started = Instant::now();
    let generator = generator(&pool, schema).await;
    let lease = generator.lease();
    assert_eq!(lease.machine_id().get(), 0);
    let first_claim = lease.claim_number();
    let before = generator.generate_async().await.unwrap();
    assert_eq!(before.machine_id().get(), 0);

    // Simulate a steal: rotate machine ID 0's claimed_at so the lease's stored
    // fencing token no longer matches, and hold every row so the re-claim
    // cannot succeed yet.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET claimed_at = NOW() + INTERVAL '1 second', \
         reclaimable_after = NOW() + INTERVAL '1 hour'",
        qualified(schema)
    )))
    .execute(&pool)
    .await
    .unwrap();

    // The first heartbeat (20 s after the claim) notices the fencing mismatch
    // and must poison the lease then, well before the claim's own 45 s
    // deadline would.
    while !lease.is_poisoned() {
        assert!(
            started.elapsed() < Duration::from_secs(40),
            "lease not poisoned by the detected steal"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        generator.generate_async().await,
        Err(PgGenerateError::MachineIdLeaseLost)
    );
    assert_eq!(
        lease.claim_number(),
        first_claim,
        "nothing was free to claim"
    );

    // Free machine ID 1; the re-claim lands on it and generation resumes.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET claimed_at = NULL, reclaimable_after = NULL WHERE machine_id = 1",
        qualified(schema)
    )))
    .execute(&pool)
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while lease.machine_id().get() != 1 || lease.is_poisoned() {
        assert!(
            Instant::now() < deadline,
            "lease did not re-acquire (machine_id={}, poisoned={})",
            lease.machine_id().get(),
            lease.is_poisoned(),
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_ne!(lease.claim_number(), first_claim);
    let after = generator.generate_async().await.unwrap();
    assert_eq!(after.machine_id().get(), 1);
}

/// A steal whose thief released gracefully makes the holder re-claim the same
/// machine ID; the generator must move to the new claim and issue above the
/// thief's floor.
#[tokio::test]
async fn same_machine_id_reclaim_follows_the_thief_floor() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_same_id";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;

    let generator = generator(&pool, schema).await;
    let lease = generator.lease();
    assert_eq!(lease.machine_id().get(), 0);
    let first_claim = lease.claim_number();
    generator.generate_async().await.unwrap();

    // The "thief" claimed row 0 and released it with a floor that will still
    // be a couple of seconds ahead when the first heartbeat (20 s after the
    // claim) finds the steal and re-claims.
    let thief_floor = db_now_ms(&pool).await + 22_000;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET claimed_at = NULL, reclaimable_after = NULL, issued_through_ms = $1 \
         WHERE machine_id = 0",
        qualified(schema)
    )))
    .bind(thief_floor)
    .execute(&pool)
    .await
    .unwrap();

    let deadline = Instant::now() + Duration::from_secs(40);
    while lease.claim_number() == first_claim {
        assert!(Instant::now() < deadline, "steal never detected");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(lease.machine_id().get(), 0, "re-claims the same machine ID");
    assert_eq!(lease.claim().issued_through(), Some(thief_floor as u64));
    let id = tokio::time::timeout(Duration::from_secs(15), generator.generate_async())
        .await
        .expect("generation hung")
        .expect("generation must resume on the same machine ID");
    assert_eq!(id.machine_id().get(), 0);
    assert!(
        id.window_start_ms(Epoch::DEFAULT) as i64 > thief_floor,
        "issued at or below the thief's floor"
    );
}

/// A claim whose `COMMIT` fails was rolled back: `build()` reports the database
/// error and leaves the row unclaimed, and once commits succeed the same row is
/// claimed.
#[tokio::test]
async fn build_fails_when_the_claim_does_not_commit() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_claim_commit";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;
    let unclaimed = row(&pool, schema, 0).await;
    refuse_commits(&pool, schema).await;

    let result = PgMachineIdLease::builder(pool.clone())
        .schema_name(schema)
        .unwrap()
        .build()
        .await;
    match result {
        Err(PgLeaseError::Database(sqlx::Error::Database(e))) => assert!(
            e.message().contains("commit refused"),
            "expected the refused COMMIT's error, got {e}"
        ),
        other => panic!("expected the refused COMMIT's error, got {other:?}"),
    }
    assert_eq!(refused_commits(&pool, schema).await, 1);
    assert_eq!(
        row(&pool, schema, 0).await,
        unclaimed,
        "the claim rolled back"
    );

    allow_commits(&pool, schema).await;
    let l = lease(&pool, schema).await;
    assert_eq!(l.machine_id().get(), 0);
    assert!(!l.is_poisoned());
}

/// A heartbeat whose `COMMIT` fails renewed nothing and records nothing: the
/// lease poisons at its bootloop deadline, 45 s after the claim. The retry 30 s
/// after the failed heartbeat renews the row, which is still the lease's (its
/// deadline is 60 s after the claim), and generation resumes on the same claim.
#[tokio::test]
async fn a_heartbeat_that_does_not_commit_records_nothing() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_heartbeat_commit";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;

    let started = Instant::now();
    let generator = generator(&pool, schema).await;
    let lease = generator.lease();
    assert_eq!(lease.machine_id().get(), 0);
    let first_claim = lease.claim_number();
    let claimed = row(&pool, schema, 0).await;

    // The first heartbeat (20 s after the claim) cannot commit.
    refuse_commits(&pool, schema).await;
    while refused_commits(&pool, schema).await == 0 {
        assert!(
            started.elapsed() < Duration::from_secs(40),
            "the first heartbeat never ran"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        row(&pool, schema, 0).await,
        claimed,
        "the refused heartbeat renewed the row"
    );

    while !lease.is_poisoned() {
        assert!(
            started.elapsed() < Duration::from_secs(50),
            "lease never poisoned"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let poisoned_at = started.elapsed();
    assert!(
        poisoned_at >= BOOTLOOP_POISON_EARLIEST && poisoned_at < Duration::from_secs(47),
        "poisoned {poisoned_at:?} after the claim started"
    );
    assert_eq!(
        generator.generate_async().await,
        Err(PgGenerateError::MachineIdLeaseLost)
    );
    assert_eq!(
        refused_commits(&pool, schema).await,
        1,
        "the retry came before the bootloop deadline"
    );

    // The retry (about 50 s after the claim) commits.
    allow_commits(&pool, schema).await;
    let id = loop {
        if let Ok(id) = generator.generate_async().await {
            break id;
        }
        assert!(
            started.elapsed() < Duration::from_secs(65),
            "generation never recovered"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(id.machine_id().get(), 0);
    assert_eq!(lease.claim_number(), first_claim, "the row was re-claimed");
    let renewed = row(&pool, schema, 0).await.reclaimable_after_ms.unwrap();
    assert!(
        renewed >= claimed.reclaimable_after_ms.unwrap() + 25 * 60_000,
        "the retry did not renew the row to the full TTL"
    );
}

/// Polls until a backend waits on an ungranted advisory lock on `key`.
async fn wait_for_advisory_waiter(pool: &PgPool, key: i64) {
    let deadline = Instant::now() + Duration::from_secs(40);
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' \
             AND NOT granted AND classid = 0 AND objid::bigint = $1 AND objsubid = 1)",
        )
        .bind(key)
        .fetch_one(pool)
        .await
        .unwrap();
        if waiting {
            return;
        }
        assert!(Instant::now() < deadline, "nothing ever waited on the lock");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A lease dropped while a re-claim's `COMMIT` is in flight still releases
/// the row that `COMMIT` claims.
#[tokio::test]
async fn drop_during_reclaim_commit_releases_the_new_claim() {
    // Advisory-lock key, unique to this test: claims of this test's table
    // wait on it inside their `COMMIT`.
    const KEY: i64 = 581_400_217;
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_drop_reclaim";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;
    let table = qualified(schema);

    let lease = lease(&pool, schema).await;
    assert_eq!(lease.machine_id().get(), 0);

    // Simulate a steal of machine ID 0 by a live thief, leaving 1 free for
    // the re-claim.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {table} SET claimed_at = NOW() + INTERVAL '1 second', \
         reclaimable_after = NOW() + INTERVAL '1 hour' WHERE machine_id = 0"
    )))
    .execute(&pool)
    .await
    .unwrap();
    let thief = row(&pool, schema, 0).await;

    // A deferred trigger makes every claim take the advisory lock at
    // `COMMIT`, and this connection holds it.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION \"{schema}\".wait_on_claim() RETURNS trigger \
         LANGUAGE plpgsql AS $$ BEGIN \
             IF NEW.claimed_at IS NOT NULL \
                AND NEW.claimed_at IS DISTINCT FROM OLD.claimed_at THEN \
                 PERFORM pg_advisory_xact_lock({KEY}); \
             END IF; \
             RETURN NULL; \
         END $$; \
         CREATE CONSTRAINT TRIGGER wait_on_claim AFTER UPDATE ON {table} \
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW \
         EXECUTE FUNCTION \"{schema}\".wait_on_claim();"
    )))
    .execute(&pool)
    .await
    .unwrap();
    let mut holder = pool.acquire().await.unwrap();
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(KEY)
        .execute(&mut *holder)
        .await
        .unwrap();

    // The first heartbeat (20 s after the claim) finds the steal and
    // re-claims machine ID 1; its `COMMIT` waits on the lock.
    wait_for_advisory_waiter(&pool, KEY).await;
    drop(lease);
    sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(KEY)
        .execute(&mut *holder)
        .await
        .unwrap();

    // A floor on row 1 shows it was claimed and then released: the table
    // was seeded with none.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let row = row(&pool, schema, 1).await;
        if !row.claimed && row.floor.is_some() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the re-claimed machine ID was never released: {row:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        row(&pool, schema, 0).await,
        thief,
        "the thief's row is untouched"
    );
}

/// A lease dropped while a heartbeat is in flight does not wait for it: the
/// row is released while the heartbeat is still running.
#[tokio::test]
async fn drop_does_not_wait_for_a_heartbeat_in_flight() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_drop_heartbeat";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;
    install_clock(&pool, schema).await;
    let slow = clock_pool(schema).await;

    let lease = lease(&slow, schema).await;
    assert_eq!(lease.machine_id().get(), 0);

    // Each clock read takes 8 s, and the first heartbeat (20 s after the
    // claim) reads the clock before it updates the row.
    set_clock(&pool, schema, 0, 8.0).await;
    let heartbeat = format!("UPDATE {} SET reclaimable_after%", qualified(schema));
    let deadline = Instant::now() + Duration::from_secs(40);
    loop {
        let running: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
             WHERE state = 'active' AND query LIKE $1)",
        )
        .bind(&heartbeat)
        .fetch_one(&pool)
        .await
        .unwrap();
        if running {
            break;
        }
        assert!(Instant::now() < deadline, "the heartbeat never ran");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let dropped = Instant::now();
    drop(lease);
    let released = wait_released(&pool, schema, 0).await;
    assert!(
        dropped.elapsed() < Duration::from_secs(4),
        "the release waited {:?} for the heartbeat",
        dropped.elapsed()
    );
    assert!(released.floor.is_some());
    assert_eq!(released.reclaimable_after_ms, None);
}

// --- Clock-skew guard -------------------------------------------------------

/// `build()` refuses a host whose clock disagrees with the database's, in
/// either direction, and releases the row it claimed with its floor intact.
#[tokio::test]
async fn build_fails_on_clock_skew_and_releases_the_row() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_skew_build";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;
    install_clock(&pool, schema).await;
    // Behind both the real and the shifted database clocks, so the floor-less
    // release leaves the row claimable at once rather than parked.
    let floor = db_now_ms(&pool).await - 120_000;
    set_floor(&pool, schema, 0, floor).await;
    let skewed = clock_pool(schema).await;

    // Positive offsets put the database ahead, so the host is behind.
    for db_ahead_ms in [60_000i64, -60_000] {
        set_clock(&pool, schema, db_ahead_ms, 0.0).await;
        let result = PgMachineIdLease::builder(skewed.clone())
            .schema_name(schema)
            .unwrap()
            .build()
            .await;
        match result {
            Err(PgLeaseError::ClockSkew { offset_ms, rtt_ms }) => {
                assert!(
                    (offset_ms + db_ahead_ms).abs() < 2_000,
                    "offset {offset_ms} ms for a database {db_ahead_ms} ms ahead"
                );
                assert!(rtt_ms >= 0);
            }
            other => panic!("expected ClockSkew, got {other:?}"),
        }
        // The release is awaited by `build()`: no polling needed.
        assert_eq!(
            row(&pool, schema, 0).await,
            Row {
                claimed: false,
                reclaimable_after_ms: None,
                floor: Some(floor),
            }
        );
    }

    // With the clocks in agreement, the same pool claims the same row.
    set_clock(&pool, schema, 0, 0.0).await;
    let l = lease(&skewed, schema).await;
    assert_eq!(l.machine_id().get(), 0);
    assert!(!l.is_poisoned());
}

/// A claim whose round trip is too slow to judge is re-sampled, and succeeds
/// once a re-sample is verified.
#[tokio::test]
async fn build_resamples_an_inconclusive_claim() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_skew_slow";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;
    install_clock(&pool, schema).await;
    // The claim statement reads the clock three times (≥ 9 s, wider than the
    // 2 × 5 s tolerance allows); a bare re-sample reads it once (3 s).
    set_clock(&pool, schema, 0, 3.0).await;
    let slow = clock_pool(schema).await;

    let started = Instant::now();
    let l = lease(&slow, schema).await;
    assert!(started.elapsed() >= Duration::from_secs(12));
    assert_eq!(l.machine_id().get(), 0);
    assert!(!l.is_poisoned());
    let claim = l.claim();
    let id = l
        .confirm(&claim, claim.generator().generate().unwrap())
        .unwrap();
    assert_eq!(id.machine_id().get(), 0);
}

/// A claim that is never verified fails like a skewed one.
#[tokio::test]
async fn build_fails_when_every_sample_is_inconclusive() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_skew_never";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;
    install_clock(&pool, schema).await;
    let floor = db_now_ms(&pool).await - 1_000;
    set_floor(&pool, schema, 0, floor).await;
    // Every clock read takes 6 s, so no bracket is ever narrow enough.
    set_clock(&pool, schema, 0, 6.0).await;
    let slow = clock_pool(schema).await;

    let result = PgMachineIdLease::builder(slow)
        .schema_name(schema)
        .unwrap()
        .build()
        .await;
    match result {
        Err(PgLeaseError::ClockSkew { rtt_ms, .. }) => assert!(rtt_ms >= 6_000),
        other => panic!("expected ClockSkew, got {other:?}"),
    }
    let row = row(&pool, schema, 0).await;
    assert!(!row.claimed);
    assert_eq!(row.floor, Some(floor));
}

/// A heartbeat that finds the clocks disagreeing poisons generation with
/// `ClockSkew`; a later verified heartbeat restores it.
#[tokio::test]
async fn heartbeat_skew_poisons_then_recovers() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_skew_heartbeat";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;
    install_clock(&pool, schema).await;
    let skewed = clock_pool(schema).await;

    let generator = generator(&skewed, schema).await;
    let machine_id = generator.machine_id();
    generator.generate_async().await.unwrap();

    // The first heartbeat (20 s after the claim) sees the database 60 s ahead.
    set_clock(&pool, schema, 60_000, 0.0).await;
    let deadline = Instant::now() + Duration::from_secs(35);
    loop {
        match generator.generate_async().await {
            Err(PgGenerateError::ClockSkew { offset_ms, .. }) => {
                assert!((offset_ms + 60_000).abs() < 2_000, "offset {offset_ms}");
                break;
            }
            Ok(_) => {}
            Err(e) => panic!("expected ClockSkew, got {e:?}"),
        }
        assert!(Instant::now() < deadline, "heartbeat never reported skew");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(generator.is_poisoned());
    assert_eq!(
        generator.machine_id(),
        machine_id,
        "the lease is still held"
    );

    // The next heartbeat (30 s backoff) is verified and clears the poison.
    set_clock(&pool, schema, 0, 0.0).await;
    let deadline = Instant::now() + Duration::from_secs(40);
    let id = loop {
        if let Ok(id) = generator.generate_async().await {
            break id;
        }
        assert!(Instant::now() < deadline, "generation never recovered");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(id.machine_id(), machine_id);
    assert!(!generator.is_poisoned());
}

/// A heartbeat whose round trip is too slow to judge renews the row but records
/// nothing: generation is not skew-poisoned, the lease still poisons at its
/// bootloop deadline, 45 s after the claim, and it recovers only at the retry
/// 30 s after the slow heartbeat.
#[tokio::test]
async fn inconclusive_heartbeat_renews_the_row_but_records_nothing() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_skew_heartbeat_slow";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;
    install_clock(&pool, schema).await;
    let clocked = clock_pool(schema).await;

    let started = Instant::now();
    let generator = generator(&clocked, schema).await;
    assert_eq!(generator.machine_id().get(), 0);
    let claimed = row(&pool, schema, 0).await.reclaimable_after_ms.unwrap();

    // Two 3 s clock reads: the first heartbeat (20 s after the claim) takes
    // about 6 s, too slow to verify, and the clocks agree, so not skewed.
    set_clock(&pool, schema, 0, 3.0).await;
    let renewed = wait_renewed(&pool, schema, 0, claimed, Duration::from_secs(40)).await;
    let slow_heartbeat_done = Instant::now();
    assert!(
        renewed - claimed >= 25 * 60_000,
        "renewed {} s past the claim's deadline, not to the full TTL",
        (renewed - claimed) / 1000
    );

    // The retry samples a fast clock again.
    set_clock(&pool, schema, 0, 0.0).await;
    // Give the lease task time to act on the slow sample.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        started.elapsed() < Duration::from_secs(40),
        "the slow heartbeat ended too close to the bootloop deadline"
    );
    generator
        .generate_async()
        .await
        .expect("still inside the bootloop deadline and not skew-poisoned");

    while !generator.is_poisoned() {
        assert!(
            started.elapsed() < Duration::from_secs(50),
            "lease never poisoned"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let poisoned_at = started.elapsed();
    assert!(
        poisoned_at >= BOOTLOOP_POISON_EARLIEST && poisoned_at < Duration::from_secs(47),
        "poisoned {poisoned_at:?} after the claim started"
    );
    assert_eq!(
        generator.generate_async().await,
        Err(PgGenerateError::MachineIdLeaseLost)
    );

    let id = loop {
        if let Ok(id) = generator.generate_async().await {
            break id;
        }
        assert!(
            slow_heartbeat_done.elapsed() < Duration::from_secs(40),
            "generation never recovered"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let recovered_after = slow_heartbeat_done.elapsed();
    assert!(
        recovered_after >= Duration::from_secs(25),
        "recovered {recovered_after:?} after the slow heartbeat; the retry comes after 30 s"
    );
    assert_eq!(id.machine_id().get(), 0);
}

/// A heartbeat whose round trip is too slow to judge leaves a skew poison as it
/// was: generation still fails with the skewed sample's estimate.
#[tokio::test]
async fn inconclusive_heartbeat_leaves_the_skew_poison() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_skew_heartbeat_keep";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;
    install_clock(&pool, schema).await;
    let clocked = clock_pool(schema).await;

    let generator = generator(&clocked, schema).await;
    assert_eq!(generator.machine_id().get(), 0);
    generator.generate_async().await.unwrap();

    // The first heartbeat (20 s after the claim) sees the database 60 s ahead.
    set_clock(&pool, schema, 60_000, 0.0).await;
    let deadline = Instant::now() + Duration::from_secs(35);
    let skewed = loop {
        match generator.generate_async().await {
            Err(e @ PgGenerateError::ClockSkew { offset_ms, .. }) => {
                assert!((offset_ms + 60_000).abs() < 2_000, "offset {offset_ms}");
                break e;
            }
            Ok(_) => {}
            Err(e) => panic!("expected ClockSkew, got {e:?}"),
        }
        assert!(Instant::now() < deadline, "heartbeat never reported skew");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let renewed = row(&pool, schema, 0).await.reclaimable_after_ms.unwrap();

    // The next heartbeat (30 s backoff) takes two 3 s clock reads, too slow to
    // judge.
    set_clock(&pool, schema, 0, 3.0).await;
    wait_renewed(&pool, schema, 0, renewed, Duration::from_secs(45)).await;
    // Give the lease task time to act on the slow sample.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        generator.generate_async().await,
        Err(skewed),
        "the slow heartbeat changed the skew poison"
    );
}

/// A background re-claim whose clock sample is skewed keeps the row but issues
/// nothing until a heartbeat verifies the clock.
#[tokio::test]
async fn skewed_reclaim_is_poisoned_until_verified() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_skew_reclaim";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;
    install_clock(&pool, schema).await;
    let skewed = clock_pool(schema).await;

    let generator = generator(&skewed, schema).await;
    assert_eq!(generator.machine_id().get(), 0);
    let first_claim = generator.lease().claim_number();
    generator.generate_async().await.unwrap();

    // Steal row 0 and hold it, and put the database clock 10 s ahead so the
    // re-claim (of row 1) samples a skewed clock. (The re-claim's seed comes
    // from that clock, so a larger offset would delay the first ID after
    // recovery by as much.)
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET claimed_at = NOW() + INTERVAL '1 second', \
         reclaimable_after = NOW() + INTERVAL '1 hour' WHERE machine_id = 0",
        qualified(schema)
    )))
    .execute(&pool)
    .await
    .unwrap();
    set_clock(&pool, schema, 10_000, 0.0).await;

    let deadline = Instant::now() + Duration::from_secs(40);
    while generator.lease().claim_number() == first_claim {
        assert!(Instant::now() < deadline, "steal never detected");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(generator.machine_id().get(), 1);
    assert!(
        generator.is_poisoned(),
        "unverified re-claim must be poisoned"
    );
    assert!(matches!(
        generator.generate_async().await,
        Err(PgGenerateError::ClockSkew { .. })
    ));

    // Clocks agree again: the new claim's first heartbeat (20 s) verifies it.
    set_clock(&pool, schema, 0, 0.0).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    let id = loop {
        if let Ok(id) = generator.generate_async().await {
            break id;
        }
        assert!(Instant::now() < deadline, "generation never recovered");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(id.machine_id().get(), 1);
}

/// Self-poison deadlines count from just before the claim statement (`t0`),
/// not from when it returned: a slow but verified claim poisons 45 s after it
/// started.
#[tokio::test]
async fn deadlines_count_from_before_the_claim_statement() {
    let Some(pool) = pool().await else { return };
    let schema = "snowdrop_test_anchor";
    drop_schema(&pool, schema).await;
    provision(&pool, schema).await;
    install_clock(&pool, schema).await;
    // Three 1.5 s clock reads: the claim statement takes 4.5 s, and its sample
    // (taken at most 4.5 s after t0) still verifies.
    set_clock(&pool, schema, 0, 1.5).await;
    let slow = clock_pool(schema).await;

    let started = Instant::now();
    let lease = lease(&slow, schema).await;
    let claim_took = started.elapsed();
    assert!(
        claim_took >= Duration::from_secs(4) && claim_took < Duration::from_secs(6),
        "claim took {claim_took:?}; expected one slow, verified statement"
    );
    assert!(!lease.is_poisoned());

    // Two 6 s reads make every later sample inconclusive, so the first
    // heartbeat extends nothing and the bootloop deadline stands.
    set_clock(&pool, schema, 0, 6.0).await;
    while !lease.is_poisoned() {
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "lease never poisoned"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let poisoned_at = started.elapsed();
    // Anchored at t0 (just after `started`); anchoring after the statement
    // would add its 4.5 s.
    assert!(
        poisoned_at >= BOOTLOOP_POISON_EARLIEST && poisoned_at < Duration::from_secs(47),
        "poisoned {poisoned_at:?} after the claim started"
    );
}
