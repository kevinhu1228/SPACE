//! Concurrency and clock-skew coverage for restore claims and revert evidence.

use std::time::Duration;

use pplx_space_db_test_fixtures::{
    SEED_ORG_ID as ORG, SEED_USER_ID as USR, try_pg_test_db_with_max_connections as try_db,
};
use pplx_space_node_model::SubstrateKind as Sub;
use pplx_space_postgres_pool::{Db, DbError, DbErrorKind};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle as Lc};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::OffsetDateTime as Ts;
use uuid::Uuid;

use super::{
    RestoreClaimError, advance_fresh_restore_claim_cutoff as adv_cutoff,
    claim_evacuation_restore_checked as claim_e, claim_user_restore_checked as claim_u,
    restore_revert_evidence, revert_restore_claim_lifecycle_preserving_window as rev_lc,
    revert_restore_claim_retiring_placement_preserving_window as rev_win,
};
use crate::direct::claim_restore_lease_checked as claim_d;
use crate::quarantine::rollback_restore_retirable;
use crate::restore_dispatch_fence::{
    fence_unsent_user_restore as fence_u, release_reverted_user_restore_fence as rel_fence,
    take_over_unsent_user_restore as take_over_u,
};
use crate::restore_pin::{pin_restore_source, restore_pin_state};
use crate::restore_source::{
    RestoreSourceMode as Mode, RestoreSourcePlacement as Place, RestoreSourceSelection as Sel,
    SuspendRestoreSnapshot as SnapMode, select_restore_source, stopped_evacuation_restore_source,
    suspend_restore_storage_uri,
};

enum Snap<'a> {
    Suspend(i64, f64, &'a str, Option<&'a str>),
    Disk(Uuid, f64, Option<&'a str>),
    Named(f64),
}

type State = (String, Ts, Option<Uuid>, Option<Ts>, Option<String>);

async fn seed_sb(pool: &PgPool, kind: Option<u8>, disk: Option<Uuid>) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    let (sub, lc, tgt) = match kind {
        Some(0) => (Sub::Kubernetes, "suspended", None),
        Some(1) => (Sub::Kubernetes, "suspended", Some("started")),
        Some(_) => (Sub::Space, "suspended", None),
        None => (Sub::Kubernetes, "stopped", Some("stopped")),
    };
    let (ak, ao) = disk.map(|_| ("disk", "stop")).unzip();
    let q = sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, template_id, network_policy_generation,
             evacuation_restore_target, current_local_artifact_id, current_local_artifact_kind,
             current_local_artifact_origin, lifecycle_changed_at, placement_changed_at)
         VALUES ($1, $2, $3, $4, $5, 'tmpl-rl', 1, $6, $7, $8, $9, NOW() - INTERVAL '10m', NOW() - INTERVAL '20m')"
    );
    let q = sqlx::query(q).bind(id).bind(USR).bind(ORG);
    let q = q.bind(sub).bind(lc).bind(tgt);
    q.bind(disk).bind(ak).bind(ao).execute(pool).await?;
    Ok(id)
}

async fn claim(pool: &PgPool, kind: u8, id: SandboxId) -> Result<bool, RestoreClaimError> {
    let tok = Uuid::now_v7();
    let got = match kind {
        0 => claim_u(pool, id, 60, tok, 60, None).await?.is_some(),
        1 => {
            let c = Some(Lc::Started);
            claim_e(pool, id, 60, 60, c).await?.is_some()
        }
        _ => claim_d(pool, id, 60, tok).await?.is_some(),
    };
    Ok(got)
}

async fn ins_snap(
    ex: impl sqlx::PgExecutor<'_>,
    id: SandboxId,
    spec: Snap<'_>,
) -> Result<(Uuid, Ts), sqlx::Error> {
    let (sn, mut art) = (Uuid::now_v7(), Uuid::now_v7());
    let (ty, st, orig, g, secs, uri) = match spec {
        Snap::Suspend(g, s, st, u) => ("full", st, "suspend", Some(g), s, u),
        Snap::Disk(a, s, u) => {
            art = a;
            ("disk", "ready", "stop", None, s, u)
        }
        Snap::Named(s) => ("full", "ready", "snapshot", None, s, None),
    };
    let name = (orig == "snapshot").then_some("named");
    let q = sql!(
        "WITH ins AS (INSERT INTO snapshots (id, sandbox_id, type, state, \"timestamp\", local_artifact_id,
             artifact_kind, artifact_origin, artifact_snapshot_name, generation, org_id)
         VALUES ($1, $2, $3, $11, clock_timestamp() + make_interval(secs => $7), $4, $3, $5, $8, $6, $9) RETURNING id, \"timestamp\"),
         loc AS (INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         SELECT id, $10, $9 FROM ins WHERE $10::TEXT IS NOT NULL) SELECT id, \"timestamp\" FROM ins"
    );
    let q = sqlx::query_as(q).bind(sn).bind(id).bind(ty);
    let q = q.bind(art).bind(orig).bind(g).bind(secs);
    let q = q.bind(name).bind(ORG).bind(uri).bind(st);
    q.fetch_one(ex).await
}

async fn set_secs<T>(pool: &PgPool, row_id: T, is_snap: bool, secs: f64) -> TestResult
where
    T: for<'q> sqlx::Encode<'q, sqlx::Postgres> + sqlx::Type<sqlx::Postgres> + Send,
{
    let q_sn = sql!(
        "UPDATE snapshots SET \"timestamp\" = clock_timestamp() + make_interval(secs => $2) WHERE id = $1"
    );
    let q_sb = sql!(
        "UPDATE sandboxes SET placement_changed_at = clock_timestamp() + make_interval(secs => $2) WHERE id = $1"
    );
    let q = if is_snap { q_sn } else { q_sb };
    sqlx::query(q).bind(row_id).bind(secs).execute(pool).await?;
    Ok(())
}

async fn row_state(ex: impl sqlx::PgExecutor<'_>, id: SandboxId) -> Result<State, sqlx::Error> {
    let q = sql!(
        "SELECT lifecycle, lifecycle_changed_at, restore_lease_token,
                restore_lease_expires_at, evacuation_restore_target FROM sandboxes WHERE id = $1"
    );
    sqlx::query_as(q).bind(id).fetch_one(ex).await
}

fn is_ahead(err: &RestoreClaimError, id: SandboxId) -> bool {
    matches!(err, RestoreClaimError::CaptureAheadOfClock { sandbox_id } if *sandbox_id == id)
}

#[tokio::test(flavor = "current_thread")]
async fn advance_cutoff_past_lock_wait_and_retry_preserves_it() -> TestResult {
    let Some(db) = try_db(4).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let q_blk = sql!(
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity a WHERE $1 = ANY(pg_blocking_pids(a.pid)))"
    );
    let q_cut = sql!("SELECT lifecycle_changed_at FROM sandboxes WHERE id = $1");
    let q_exp = sql!(
        "UPDATE sandboxes SET restore_lease_expires_at = NOW() - INTERVAL '1s' WHERE id = $1 AND restore_lease_token IS NOT NULL"
    );
    let q_loc = sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id) VALUES ($1, $2, $3)"
    );
    let q_pid = sql!("SELECT pg_backend_pid()");
    let q_ks = sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR KEY SHARE");
    for kind in 0..3u8 {
        let id = seed_sb(pool, Some(kind), None).await?;
        let (pre_u, post_u) = (format!("s3://t/pre-{id}"), format!("s3://t/post-{id}"));
        let mut ks = pool.begin().await?;
        let pid: i32 = sqlx::query_scalar(q_pid).fetch_one(&mut *ks).await?;
        sqlx::query(q_ks).bind(id).execute(&mut *ks).await?;
        let writer = async {
            let dl = tokio::time::Instant::now() + Duration::from_secs(5);
            while !sqlx::query_scalar::<_, bool>(q_blk)
                .bind(pid)
                .fetch_one(pool)
                .await?
            {
                assert!(tokio::time::Instant::now() <= dl);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
            let s5 = Snap::Suspend(5, 0.0, "ready", None);
            let (pre_id, pre_ts) = ins_snap(&mut *ks, id, s5).await?;
            ks.commit().await?;
            let q = sqlx::query(q_loc).bind(pre_id).bind(&pre_u);
            q.bind(ORG).execute(pool).await?;
            TestResult::Ok(pre_ts)
        };
        let fut = async { tokio::join!(claim(pool, kind, id), writer) };
        let (won, pre_ts) = tokio::time::timeout(Duration::from_secs(10), fut).await?;
        let cutoff: Ts = sqlx::query_scalar(q_cut).bind(id).fetch_one(pool).await?;
        assert!(won? && cutoff > pre_ts?);
        tokio::time::sleep(Duration::from_millis(10)).await;
        let s6 = Snap::Suspend(6, 0.0, "ready", Some(&post_u));
        let (_, post_ts) = ins_snap(pool, id, s6).await?;
        assert!(post_ts > cutoff);
        sqlx::query(q_exp).bind(id).execute(pool).await?;
        assert!(claim(pool, kind, id).await?);
        let retry_cut: Ts = sqlx::query_scalar(q_cut).bind(id).fetch_one(pool).await?;
        assert_eq!(retry_cut, cutoff);
        let sel = select_restore_source(pool, id, Mode::Retry, Place::Any).await?;
        assert!(matches!(&sel, Sel::Selected(s) if s.storage_connection_string == pre_u));
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn ahead_of_clock_guards_stopped_evacuation_and_revert_evidence() -> TestResult {
    let Some(db) = try_db(4).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let q_pin = sql!(
        "UPDATE sandboxes SET current_local_artifact_id = COALESCE((SELECT local_artifact_id FROM snapshots WHERE id = $2), $2),
                current_local_artifact_kind = 'full', current_local_artifact_origin = 'suspend' WHERE id = $1"
    );
    for case in 0..5u8 {
        for kind in 0..3u8 {
            let id = seed_sb(pool, Some(kind), None).await?;
            let bu = format!("s3://t/b-{id}");
            let (base, _) = ins_snap(pool, id, Snap::Suspend(4, 0.0, "ready", Some(&bu))).await?;
            let mut newest = base;
            match case {
                0 => {
                    ins_snap(pool, id, Snap::Disk(Uuid::now_v7(), 3600.0, None)).await?;
                }
                1 => set_secs(pool, id, false, 3600.0).await?,
                2 | 3 => {
                    sqlx::query(q_pin).bind(id).bind(base).execute(pool).await?;
                    ins_snap(pool, id, Snap::Named(3600.0)).await?;
                    if case == 3 {
                        set_secs(pool, base, true, 3600.0).await?;
                    }
                }
                _ => {
                    let nu = format!("s3://t/n-{id}");
                    let s5 = Snap::Suspend(5, 3600.0, "ready", Some(&nu));
                    newest = ins_snap(pool, id, s5).await?.0;
                }
            }
            let before = row_state(pool, id).await?;
            if matches!(case, 0 | 2) {
                assert!(claim(pool, kind, id).await?);
                continue;
            }
            let mut tx = pool.begin().await?;
            let tx_err = adv_cutoff(&mut *tx, id).await.unwrap_err();
            assert!(is_ahead(&tx_err, id) && row_state(&mut *tx, id).await? == before);
            let db_err = DbError::from(tx_err);
            assert!(db_err.is_lock_contention() && db_err.kind() == DbErrorKind::LockNotAvailable);
            tx.rollback().await?;
            assert!(is_ahead(&claim(pool, kind, id).await.unwrap_err(), id));
            assert_eq!(row_state(pool, id).await?, before);
            if case == 4 {
                set_secs(pool, newest, true, 0.0).await?;
                assert!(claim(pool, kind, id).await?);
            } else if case == 1 {
                set_secs(pool, id, false, -1800.0).await?;
                assert!(claim(pool, kind, id).await?);
            }
        }
    }
    let disk_art = Uuid::now_v7();
    let sid = seed_sb(pool, None, Some(disk_art)).await?;
    let du = format!("s3://t/d-{sid}");
    ins_snap(pool, sid, Snap::Disk(disk_art, 0.0, Some(&du))).await?;
    ins_snap(pool, sid, Snap::Named(3600.0)).await?;
    let c = Some(Lc::Stopped);
    let r = claim_e(pool, sid, 60, 60, c).await?.unwrap();
    let src = stopped_evacuation_restore_source(pool, sid).await?.unwrap();
    assert!(r.restore_lease_token.is_none() && src.storage_connection_string == du);
    let q_exec = sql!(
        "INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, active, created_at)
         VALUES ($1, 1, $2, 'default', TRUE, NOW())"
    );
    let q_inact = sql!("UPDATE sandbox_k8s_executions SET active = FALSE WHERE sandbox_id = $1");
    let (ok, bad) = ("ready", "failed");
    let (t7ok, t7bad, t9ok) = (Some((-700.0, ok)), Some((-700.0, bad)), Some((-900.0, ok)));
    for (idx, g4, g5, post, exp) in [
        (0u8, t7bad, (-900.0, ok), 0u8, (false, false, false)),
        (1, t9ok, (-700.0, bad), 0, (false, false, false)),
        (2, t7ok, (-900.0, bad), 0, (true, false, true)),
        (3, t9ok, (-700.0, ok), 0, (true, false, true)),
        (4, t9ok, (-700.0, ok), 1, (false, true, true)),
        (5, None, (-800.0, bad), 0, (false, false, false)),
        (6, t9ok, (-700.0, ok), 2, (false, true, true)),
        (7, t9ok, (-700.0, ok), 3, (false, false, true)),
        (8, t9ok, (-700.0, ok), 4, (false, true, true)),
    ] {
        let id = seed_sb(pool, Some(0), None).await?;
        let (u4, u5) = (format!("s3://t/4-{id}"), format!("s3://t/5-{id}"));
        let s5 = Snap::Suspend(5, g5.0, g5.1, (g5.1 == ok).then_some(&u5));
        ins_snap(pool, id, s5).await?;
        if let Some((s4, st4)) = g4 {
            let s4 = Snap::Suspend(4, s4, st4, (st4 == ok).then_some(&u4));
            ins_snap(pool, id, s4).await?;
        }
        let tok = Uuid::now_v7();
        assert!(claim_u(pool, id, 60, tok, 60, None).await?.is_some());
        let q = sqlx::query(q_exec).bind(id).bind(format!("pod-{id}"));
        q.execute(pool).await?;
        if matches!(post, 3 | 4) {
            let q = sqlx::query(q_pin).bind(id).bind(Uuid::now_v7());
            q.execute(pool).await?;
        }
        if matches!(post, 1 | 2 | 4) {
            let g = if post == 2 { 3 } else { 6 };
            ins_snap(pool, id, Snap::Suspend(g, 1.0, bad, None)).await?;
        }
        let mut tx = pool.begin().await?;
        let ev = restore_revert_evidence(&mut *tx, id, Some(tok), None).await?;
        let got = (ev.source_proven, ev.forfeits_window, ev.retry_source_proven);
        assert_eq!(got, exp, "case {idx}");
        let ret = rollback_restore_retirable(&mut *tx, id, 1).await?;
        assert_eq!(ret, exp.0 || (exp.1 && exp.2));
        if idx == 6 {
            assert!(fence_u(&mut *tx, id, tok, 30).await?);
            rev_lc(&mut *tx, id, ev.forfeits_window).await?;
            assert!(rel_fence(&mut *tx, id, tok).await?);
            tx.commit().await?;
            let (next_tok, mut take_tx) = (Uuid::now_v7(), pool.begin().await?);
            let taken = take_over_u(&mut *take_tx, id, 60, next_tok).await?.unwrap();
            take_tx.commit().await?;
            assert_eq!(taken.restore_lease_token, Some(next_tok));
        } else if matches!(idx, 2 | 4) {
            sqlx::query(q_inact).bind(id).execute(&mut *tx).await?;
            rev_win(&mut *tx, id, ev.forfeits_window).await?;
            tx.commit().await?;
            let uri = suspend_restore_storage_uri(pool, id, SnapMode::RestoreRetrySource).await?;
            if idx == 2 {
                assert_eq!(uri.as_deref(), Some(u4.as_str()));
                let st = restore_pin_state(pool, id).await?.unwrap();
                let art = st.captures[0].local_artifact_id;
                let lc_at = st.lifecycle_changed_at.unwrap();
                assert!(
                    pin_restore_source(&Db::from(pool.clone()), id, art, lc_at, st.restore_node_id)
                        .await?
                );
                let sel = select_restore_source(pool, id, Mode::NewestFull, Place::Any).await?;
                assert!(matches!(&sel, Sel::Selected(s) if s.storage_connection_string == u4));
            } else {
                assert_eq!(row_state(pool, id).await?.0, "restoring");
                assert_eq!(uri.as_deref(), Some(u5.as_str()));
                let sel = select_restore_source(pool, id, Mode::Retry, Place::Any).await?;
                assert!(matches!(&sel, Sel::Selected(s) if s.storage_connection_string == u5));
            }
        }
    }
    Ok(())
}
