use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use axum::http::{Method, Request, Response, StatusCode};
use kube::client::Body;
use kube::runtime::watcher::Event;
use pplx_space_test_env::TestResult;
use sqlx::postgres::PgPoolOptions;
use tokio::sync::Notify;
use tower::service_fn;

use super::*;
use crate::test_fixtures::{self as rev_sd, substrate_with_store_client_proxy_port_and_pod};
use crate::{
    pod_ops::redrive::{RedriveClaimGuard, RedriveOutcome},
    store::K8sStore,
};
use pplx_space_substrate::ActivationClientAttribution;
use uuid::Uuid;

fn pod_with_uid(name: &str, uid: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": name, "namespace": "space", "uid": uid, "resourceVersion": "1" },
        "status": { "phase": "Running" }
    }))
    .expect("valid pod fixture")
}

fn json_response(status: StatusCode, body: serde_json::Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).expect("json body")))
        .expect("http response")
}

struct DeleteHarness {
    substrate: KubernetesSubstrate,
    writer: sandbox_pod_view::SandboxPodWriter,
    publisher: pod_reflector::PodEventPublisher,
    delete_seen: Arc<Notify>,
    first_get_seen: Arc<Notify>,
    gets: Arc<AtomicUsize>,
}

#[derive(Clone)]
struct DeleteServerState {
    delete_seen: Arc<Notify>,
    first_get_seen: Arc<Notify>,
    gets: Arc<AtomicUsize>,
    queue: Arc<Mutex<Vec<(StatusCode, serde_json::Value)>>>,
    delete_pod: Pod,
}

fn build_harness(
    seeded: Vec<Pod>,
    delete_pod: Pod,
    get_replies: Vec<(StatusCode, serde_json::Value)>,
) -> Result<DeleteHarness, Box<dyn std::error::Error + Send + Sync>> {
    let state = DeleteServerState {
        delete_seen: Arc::new(Notify::new()),
        first_get_seen: Arc::new(Notify::new()),
        gets: Arc::new(AtomicUsize::new(0)),
        queue: Arc::new(Mutex::new(get_replies)),
        delete_pod,
    };
    let svc_state = state.clone();
    let svc = service_fn(move |req: Request<Body>| {
        let st = svc_state.clone();
        async move {
            match *req.method() {
                Method::DELETE => {
                    st.delete_seen.notify_one();
                    Ok::<_, std::convert::Infallible>(json_response(
                        StatusCode::OK,
                        serde_json::to_value(&st.delete_pod).expect("pod json"),
                    ))
                }
                Method::GET => {
                    if st.gets.fetch_add(1, Ordering::Relaxed) == 0 {
                        st.first_get_seen.notify_one();
                    }
                    let (status, body) = st.queue.lock().expect("response queue").remove(0);
                    Ok(json_response(status, body))
                }
                ref other => panic!("unexpected method {other}"),
            }
        }
    });
    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(1))
        .connect_lazy("postgres://postgres@127.0.0.1:1/postgres")?;
    let mut substrate = substrate_with_store_client_proxy_port_and_pod(
        pool,
        Client::new(svc, "space"),
        DEFAULT_SANDBOX_PROXY_PORT,
        None,
    );
    let (pod_store, _, writer) = sandbox_pod_view::seeded_sandbox_pod_cache(seeded);
    let (pod_events, publisher) = pod_reflector::PodEvents::new();
    substrate.pod_store = pod_store;
    substrate.pod_events = pod_events;
    substrate.k8s.k8s_blocking_delete_timeout = Duration::from_secs(30);
    Ok(DeleteHarness {
        substrate,
        writer,
        publisher,
        delete_seen: state.delete_seen,
        first_get_seen: state.first_get_seen,
        gets: state.gets,
    })
}

async fn wait_subscriber(publisher: &pod_reflector::PodEventPublisher) {
    while publisher.receiver_count() == 0 {
        tokio::task::yield_now().await;
    }
    tokio::task::yield_now().await;
}

fn emit(
    writer: &mut sandbox_pod_view::SandboxPodWriter,
    publisher: &pod_reflector::PodEventPublisher,
    ev: Event<SandboxPodView>,
) {
    writer.apply_watcher_event(&ev);
    publisher.record_watcher_event(&ev);
}

#[tokio::test(start_paused = true)]
async fn blocking_delete_if_uid_confirms_early_when_same_name_successor_replaces_uid() -> TestResult
{
    let pod_name = "space-sbx-same-name-g1";
    let expected_uid = PodUid::parse("target-uid-1")?;
    let successor = pod_with_uid(pod_name, "successor-uid-2");
    let mut h = build_harness(
        vec![pod_with_uid(pod_name, expected_uid.as_str())],
        successor.clone(),
        vec![(StatusCode::OK, serde_json::to_value(&successor)?)],
    )?;

    let started = Instant::now();
    let del = h
        .substrate
        .k8s_blocking_delete_sandbox_pod_if_uid(pod_name, &expected_uid);
    let drv = async {
        h.delete_seen.notified().await;
        wait_subscriber(&h.publisher).await;
        emit(&mut h.writer, &h.publisher, Event::Apply(successor.into()));
    };
    let (outcome, ()) = tokio::join!(del, drv);
    assert_eq!(outcome?, K8sBlockingDeleteOutcome::Deleted);
    assert_eq!(h.gets.load(Ordering::Relaxed), 1);
    assert!(Instant::now() < started + Duration::from_secs(5));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn blocking_delete_if_uid_disambiguates_stale_predecessor_cached_before_delete() -> TestResult
{
    let pod_name = "space-sbx-lagging-cache-g1";
    let expected_uid = PodUid::parse("target-uid-1")?;
    let stale = pod_with_uid(pod_name, "stale-uid-0");
    let target = pod_with_uid(pod_name, expected_uid.as_str());
    let not_found = serde_json::json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "NotFound", "code": 404});
    let mut h = build_harness(
        vec![stale.clone()],
        target.clone(),
        vec![
            (StatusCode::OK, serde_json::to_value(&target)?),
            (StatusCode::NOT_FOUND, not_found),
        ],
    )?;

    let started = Instant::now();
    let del = h
        .substrate
        .k8s_blocking_delete_sandbox_pod_if_uid(pod_name, &expected_uid);
    let drv = async {
        h.delete_seen.notified().await;
        wait_subscriber(&h.publisher).await;
        emit(&mut h.writer, &h.publisher, Event::Delete(stale.into()));
        h.first_get_seen.notified().await;
        wait_subscriber(&h.publisher).await;
        emit(
            &mut h.writer,
            &h.publisher,
            Event::Apply(target.clone().into()),
        );
        while !h.publisher.is_empty() {
            tokio::task::yield_now().await;
        }
        tokio::task::yield_now().await;
        emit(&mut h.writer, &h.publisher, Event::Delete(target.into()));
    };
    let (outcome, ()) = tokio::join!(del, drv);
    assert_eq!(outcome?, K8sBlockingDeleteOutcome::Deleted);
    assert_eq!(h.gets.load(Ordering::Relaxed), 2);
    assert!(Instant::now() < started + Duration::from_secs(5));
    Ok(())
}

use crate::store::{SandboxExecutionClaim, SandboxExecutionRow};
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;
use time::OffsetDateTime;

fn store_for(pool: &sqlx::PgPool) -> K8sStore {
    K8sStore::new(
        pool.clone(),
        "space".into(),
        ActivationClientAttribution::Enabled,
    )
}

fn sub_for(pool: &sqlx::PgPool, st: &K8sStore, client: Client) -> KubernetesSubstrate {
    let mut sub = substrate_with_store_client_proxy_port_and_pod(pool.clone(), client, 9090, None);
    sub.store = st.clone();
    sub
}

fn sub_for_slow(pool: &sqlx::PgPool, st: &K8sStore, client: Client) -> KubernetesSubstrate {
    let mut sub = sub_for(pool, st, client);
    sub.k8s.k8s_blocking_delete_timeout = Duration::from_secs(30);
    sub
}

fn not_found() -> rev_sd::KubeReply {
    rev_sd::kube_status(StatusCode::NOT_FOUND, "NotFound")
}

fn svc_unavail() -> rev_sd::KubeReply {
    rev_sd::kube_status(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
}

fn ok_status() -> rev_sd::KubeReply {
    rev_sd::kube_status(StatusCode::OK, "Success")
}

fn conflict_exists() -> rev_sd::KubeReply {
    rev_sd::kube_status(StatusCode::CONFLICT, "AlreadyExists")
}

fn view_uid(name: &str, uid: &str) -> SandboxPodView {
    SandboxPodView::from(pod_with_uid(name, uid))
}

fn view_ip(name: &str, uid: &str, ip: &str) -> SandboxPodView {
    SandboxPodView::from(pod_ip(name, uid, "Running", ip))
}

fn del_precond_uid(req: &rev_sd::KubeRequest) -> Option<String> {
    req.body
        .as_ref()
        .and_then(|b| b.pointer("/preconditions/uid"))
        .and_then(|v| v.as_str())
        .map(str::to_owned)
}

async fn seed_starting(
    pool: &sqlx::PgPool,
    st: &K8sStore,
) -> TestResult<(SandboxId, SandboxExecutionRow, OffsetDateTime)> {
    let sid = SandboxId::new();
    insert_unplaced_k8s_sandbox(pool, sid, "starting").await?;
    let row = st.ensure_active_execution_row(sid).await?;
    let lc = SandboxLifecycle::Starting;
    let ts = st
        .claim_active_execution_pod_materialization_at(sid, row.generation, lc)
        .await?
        .expect("claim timestamp");
    Ok((sid, row, ts))
}

async fn redrive_xnode(
    sub: &KubernetesSubstrate,
    path: crate::metrics::sandbox::restore::RedrivePath,
    sbx: &Sandbox,
    claim: &SandboxExecutionClaim,
    prev_uid: &str,
) -> Result<RedriveOutcome, SubstrateError> {
    sub.redrive_unschedulable_restore_cross_node_recorded(
        path,
        sbx,
        claim,
        SandboxLifecycle::Restoring,
        (Some("src"), Some(prev_uid)),
        Some("s3://b/s"),
        None,
        None,
    )
    .await
}

async fn del_rev_own(
    sub: &KubernetesSubstrate,
    sid: SandboxId,
    row: &SandboxExecutionRow,
    view: &SandboxPodView,
    ts: OffsetDateTime,
    own: (Option<Uuid>, Option<SandboxActivationAttemptId>),
) -> Result<(), SubstrateError> {
    let k = ((sid, row.pod_name.as_str(), row.generation), None);
    sub.del_revoked_pod((k, view, ts, own)).await
}

async fn del_rev(
    sub: &KubernetesSubstrate,
    sid: SandboxId,
    row: &SandboxExecutionRow,
    view: &SandboxPodView,
    ts: OffsetDateTime,
) -> Result<(), SubstrateError> {
    del_rev_own(sub, sid, row, view, ts, (None, None)).await
}

async fn reset_claim(
    st: &K8sStore,
    sid: SandboxId,
    g: i64,
    att: Option<SandboxActivationAttemptId>,
    prev_uid: Option<&str>,
) -> Result<Option<OffsetDateTime>, SubstrateError> {
    st.reset_active_execution_to_creating_at(sid, g, None, att, prev_uid)
        .await
}

async fn set_lc(pool: &sqlx::PgPool, sid: SandboxId, lc: &str) -> sqlx::Result<()> {
    let q = pplx_space_sql_locator::sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1");
    sqlx::query(q)
        .bind(sid)
        .bind(lc)
        .execute(pool)
        .await
        .map(|_| ())
}

async fn active_uid_ip(
    st: &K8sStore,
    sid: SandboxId,
) -> Result<Option<(Option<String>, Option<String>)>, SubstrateError> {
    Ok(st
        .active_execution_status(sid)
        .await?
        .map(|r| (r.pod_uid.map(|u| u.to_string()), r.pod_ip)))
}

async fn active_uid(st: &K8sStore, sid: SandboxId) -> Result<Option<String>, SubstrateError> {
    Ok(active_uid_ip(st, sid).await?.and_then(|(u, _)| u))
}

async fn pin_uid(st: &K8sStore, sid: SandboxId, g: i64, uid: &str) -> Result<(), SubstrateError> {
    pin_uid_ip(st, sid, g, uid, None).await.map(|_| ())
}

async fn pin_uid_ip(
    st: &K8sStore,
    sid: SandboxId,
    g: i64,
    uid: &str,
    ip: Option<&str>,
) -> Result<Option<crate::store::ActiveExecutionState>, SubstrateError> {
    st.persist_pod_metadata(sid, g, Some(uid), ip, None).await
}

async fn clear_exec_ip(pool: &sqlx::PgPool, sid: SandboxId) -> sqlx::Result<()> {
    sqlx::query(pplx_space_sql_locator::sql!(
        "UPDATE sandbox_k8s_executions SET pod_ip = NULL, state = 'created' WHERE sandbox_id = $1 AND active"
    ))
    .bind(sid)
    .execute(pool)
    .await
    .map(|_| ())
}

#[tokio::test]
async fn cancelled_del_revoked_pod_finishes_delete_and_clears_revoked_map() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let delete_entered = Arc::new(Notify::new());
    let release_delete = Arc::new(Notify::new());
    let seen_uid = Arc::new(Mutex::new(None::<String>));
    let delete_calls = Arc::new(AtomicUsize::new(0));
    let shared = Arc::new((
        Arc::clone(&delete_entered),
        Arc::clone(&release_delete),
        Arc::clone(&seen_uid),
        Arc::clone(&delete_calls),
        pod_with_uid("placeholder", "revoked-cancel-uid"),
    ));
    let (client, _) = rev_sd::scripted_kube_client_async(move |req| {
        let shared = Arc::clone(&shared);
        async move {
            let (de, rel, su, dc, tgt) = shared.as_ref();
            match req.method {
                Method::DELETE => {
                    let call_idx = dc.fetch_add(1, Ordering::SeqCst);
                    *su.lock().expect("uid mutex") = del_precond_uid(&req);
                    if call_idx != 2 {
                        let rel_fut = rel.notified();
                        tokio::pin!(rel_fut);
                        rel_fut.as_mut().enable();
                        de.notify_one();
                        rel_fut.await;
                    }
                    if call_idx == 1 {
                        svc_unavail()
                    } else {
                        rev_sd::pod_reply(tgt)
                    }
                }
                Method::GET => not_found(),
                ref other => panic!("unexpected method {other}"),
            }
        }
    });

    let st = store_for(&db.pool);
    let substrate = sub_for(&db.pool, &st, client);
    let (sid, row, claim_ts) = seed_starting(&db.pool, &st).await?;
    let revoked_view = view_uid(&row.pod_name, "revoked-cancel-uid");
    let cleanup_done = st.revoked_cleanup_notify.notified();
    tokio::pin!(cleanup_done);
    cleanup_done.as_mut().enable();
    {
        let own = (None, row.activation_attempt_id);
        let del_fut = del_rev_own(&substrate, sid, &row, &revoked_view, claim_ts, own);
        tokio::pin!(del_fut);
        tokio::select! {
            res = &mut del_fut => panic!("expected delete to stay blocked, got {res:?}"),
            () = delete_entered.notified() => {}
        }
    }

    assert!(st.is_revoked_pod(sid, row.generation, Some("revoked-cancel-uid")));
    assert!(st.active_execution_status(sid).await?.is_some());
    tokio::time::timeout(Duration::from_secs(5), delete_entered.notified()).await?;
    release_delete.notify_one();
    tokio::time::timeout(Duration::from_secs(5), cleanup_done).await?;
    assert_eq!(delete_calls.load(Ordering::SeqCst), 3);
    let got_cancel = seen_uid.lock().expect("uid mutex").clone();
    assert_eq!(got_cancel.as_deref(), Some("revoked-cancel-uid"));
    assert!(st.active_execution_status(sid).await?.is_none());
    assert!(!st.is_revoked_pod(sid, row.generation, Some("revoked-cancel-uid")));

    let (sid_pre, row_pre, claim_pre) = seed_starting(&db.pool, &st).await?;
    let pre_view = view_uid(&row_pre.pod_name, "revoked-precommit-uid");

    let mut lock_tx = db.pool.begin().await?;
    let lock_q = pplx_space_sql_locator::sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE");
    sqlx::query(lock_q)
        .bind(sid_pre)
        .fetch_one(&mut *lock_tx)
        .await?;
    let cleanup_pre_done = st.revoked_cleanup_notify.notified();
    tokio::pin!(cleanup_pre_done);
    cleanup_pre_done.as_mut().enable();
    *seen_uid.lock().expect("uid mutex") = None;

    {
        let own = (None, row_pre.activation_attempt_id);
        let del_pre_fut = del_rev_own(&substrate, sid_pre, &row_pre, &pre_view, claim_pre, own);
        tokio::pin!(del_pre_fut);
        let timed = tokio::time::timeout(Duration::from_millis(50), &mut del_pre_fut).await;
        assert!(timed.is_err(), "expected revoked_pre to block on row lock");
    }

    assert!(!st.is_revoked_pod(sid_pre, row_pre.generation, Some("revoked-precommit-uid")));
    lock_tx.rollback().await?;
    tokio::time::timeout(Duration::from_secs(5), delete_entered.notified()).await?;
    assert!(st.is_revoked_pod(sid_pre, row_pre.generation, Some("revoked-precommit-uid")));
    release_delete.notify_one();
    tokio::time::timeout(Duration::from_secs(5), cleanup_pre_done).await?;
    let got_pre = seen_uid.lock().expect("uid mutex").clone();
    assert_eq!(got_pre.as_deref(), Some("revoked-precommit-uid"));
    assert!(st.active_execution_status(sid_pre).await?.is_none());
    assert!(!st.is_revoked_pod(sid_pre, row_pre.generation, Some("revoked-precommit-uid")));
    Ok(())
}

#[tokio::test]
async fn queued_del_revoked_pod_retries_after_first_delete_fails_under_row_lock() -> TestResult {
    use pplx_space_sql_locator::sql;

    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let st = store_for(&db.pool);
    let (sid, row, claim_ts) = seed_starting(&db.pool, &st).await?;
    set_lc(&db.pool, sid, "started").await?;

    let mk_del_sub = |code: StatusCode, reason: &'static str| {
        let cnt = Arc::new(AtomicUsize::new(0));
        let cnt_svc = Arc::clone(&cnt);
        let (client, _) = rev_sd::scripted_kube_client(move |req| {
            if req.method == Method::DELETE {
                cnt_svc.fetch_add(1, Ordering::SeqCst);
                rev_sd::kube_status(code, reason)
            } else {
                not_found()
            }
        });
        (sub_for_slow(&db.pool, &st, client), cnt)
    };
    let (substrate, first_deletes) =
        mk_del_sub(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable");
    let (second_substrate, second_deletes) = mk_del_sub(StatusCode::NOT_FOUND, "NotFound");

    let mut exec_lock_tx = db.pool.begin().await?;
    let exec_blocker_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *exec_lock_tx)
        .await?;
    sqlx::query(sql!(
        "SELECT generation FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = $2 FOR UPDATE"
    ))
    .bind(sid)
    .bind(row.generation)
    .fetch_one(&mut *exec_lock_tx)
    .await?;

    let pod_view = view_uid(&row.pod_name, "revoked-queued-uid");
    let g = row.generation;
    let spawn_del = |sub: KubernetesSubstrate| {
        let (row, v) = (row.clone(), pod_view.clone());
        tokio::spawn(async move {
            let own = (None, row.activation_attempt_id);
            del_rev_own(&sub, sid, &row, &v, claim_ts, own).await
        })
    };
    let first = spawn_del(substrate.clone());

    let wait_blocked_by = |blocker_pid: i32| {
        let pool = db.pool.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(5), async move {
                loop {
                    let waiter: Option<i32> = sqlx::query_scalar(sql!(
                        "SELECT pid FROM pg_locks WHERE NOT granted AND $1 = ANY(pg_blocking_pids(pid)) LIMIT 1"
                    ))
                    .bind(blocker_pid)
                    .fetch_optional(&pool)
                    .await?;
                    if let Some(pid) = waiter {
                        return Ok::<i32, Box<dyn std::error::Error + Send + Sync>>(pid);
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await?
        }
    };

    let first_pid = wait_blocked_by(exec_blocker_pid).await?;
    let second = spawn_del(second_substrate);

    let _second_pid = wait_blocked_by(first_pid).await?;
    exec_lock_tx.rollback().await?;

    assert!(first.await?.is_err(), "first delete must fail on 503");
    second.await??;
    assert_eq!(first_deletes.load(Ordering::SeqCst), 1);
    assert_eq!(second_deletes.load(Ordering::SeqCst), 1);
    assert!(active_uid_ip(&st, sid).await?.is_none());
    assert!(!st.is_revoked_pod(sid, g, Some("revoked-queued-uid")));
    Ok(())
}

fn pod_ip(name: &str, uid: &str, phase: &str, ip: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": name, "namespace": "space", "uid": uid, "resourceVersion": "1" },
        "status": { "phase": phase, "podIP": ip }
    }))
    .expect("valid pod with ip")
}

#[tokio::test]
async fn del_revoked_pod_and_redrive_preserve_adopted_successor_metadata() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let seen = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
    let st = store_for(&db.pool);
    let (sid, r1, ts1) = seed_starting(&db.pool, &st).await?;
    let rev = view_uid(&r1.pod_name, "revoked-uid");
    let adopted = view_ip(&r1.pod_name, "successor-uid", "10.244.0.9");
    pin_uid(&st, sid, r1.generation, "successor-uid").await?;
    set_lc(&db.pool, sid, "started").await?;
    let (ad_del, pn1) = (Arc::new(AtomicUsize::new(0)), r1.pod_name.clone());
    let ad2 = Arc::clone(&ad_del);
    let (cad, _) = rev_sd::scripted_kube_client(move |req| match req.method {
        Method::GET => rev_sd::pod_reply(&pod_ip(&pn1, "successor-uid", "Running", "10.244.0.9")),
        Method::DELETE => {
            ad2.fetch_add(1, Ordering::SeqCst);
            ok_status()
        }
        _ => not_found(),
    });
    let adopt_arg = (
        (
            (sid, r1.pod_name.as_str(), r1.generation),
            Some(SandboxLifecycle::Starting),
        ),
        &adopted,
        ts1,
        (None, None),
    );
    sub_for(&db.pool, &st, cad.clone())
        .del_revoked_pod(adopt_arg)
        .await?;
    let want_adopted = Some((Some("successor-uid".into()), Some("10.244.0.9".into())));
    assert_eq!(
        (
            ad_del.load(Ordering::SeqCst),
            active_uid_ip(&st, sid).await?
        ),
        (0, want_adopted)
    );
    for (code, reason) in [
        (StatusCode::CONFLICT, "Conflict"),
        (StatusCode::NOT_FOUND, "NotFound"),
    ] {
        let su = Arc::clone(&seen);
        let (c, _) = rev_sd::scripted_kube_client(move |req| {
            if req.method == Method::DELETE {
                su.lock().unwrap().push(del_precond_uid(req));
                rev_sd::kube_status(code, reason)
            } else {
                not_found()
            }
        });
        del_rev(&sub_for(&db.pool, &st, c), sid, &r1, &rev, ts1).await?;
        assert_eq!(
            active_uid(&st, sid).await?.as_deref(),
            Some("successor-uid")
        );
    }
    let sub_ad = sub_for(&db.pool, &st, cad);
    for lc in ["stopped", "suspended", "starting"] {
        set_lc(&db.pool, sid, lc).await?;
        del_rev(&sub_ad, sid, &r1, &adopted, ts1).await?;
        assert!(
            !st.can_delete_revoked_pod((sid, r1.generation), "successor-uid", ts1, (None, None))
                .await?
        );
    }
    let pn1s = r1.pod_name.clone();
    let (cnoip, _) = rev_sd::scripted_kube_client(move |_| {
        rev_sd::pod_reply(&pod_with_uid(&pn1s, "successor-uid"))
    });
    let stale_view = view_ip(&r1.pod_name, "successor-uid", "10.244.0.1");
    let claim_k = (sid, r1.generation, ts1, SandboxLifecycle::Starting);
    let persist_arg = (
        true,
        (claim_k, (None, None)),
        (r1.pod_name.as_str(), &stale_view),
    );
    let res_noip = sub_for(&db.pool, &st, cnoip)
        .persist_redrive_pod(persist_arg)
        .await?;
    let cur_ip = active_uid_ip(&st, sid).await?.and_then(|(_, ip)| ip);
    assert_eq!(
        (ad_del.load(Ordering::SeqCst), res_noip, cur_ip.as_deref()),
        (0, Some(()), Some("10.244.0.9"))
    );
    let pn1f = r1.pod_name.clone();
    let (cfresh, _) = rev_sd::scripted_kube_client(move |_| {
        rev_sd::pod_reply(&pod_ip(&pn1f, "successor-uid", "Running", "10.244.0.11"))
    });
    let res_fresh = sub_for(&db.pool, &st, cfresh)
        .persist_redrive_pod(persist_arg)
        .await?;
    let adopt_k = (sid, r1.generation, SandboxLifecycle::Starting);
    let adopted_ip = st
        .redrive_adopt((adopt_k, (None, None), Some("successor-uid")))
        .await?
        .and_then(|(_, ip)| ip)
        .flatten();
    assert_eq!(
        (res_fresh, adopted_ip.as_deref()),
        (Some(()), Some("10.244.0.11"))
    );
    let want_seen = vec![Some("revoked-uid".into()), Some("revoked-uid".into())];
    assert_eq!(*seen.lock().expect("seen mutex"), want_seen);
    Ok(())
}

#[tokio::test]
async fn del_revoked_pod_fences_stale_claims_and_retries_transient_delete_errors() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let st = store_for(&db.pool);
    let (sid2, r2, ts2) = seed_starting(&db.pool, &st).await?;
    let ts2_next = st
        .claim_active_execution_pod_materialization_at(
            sid2,
            r2.generation,
            SandboxLifecycle::Starting,
        )
        .await?
        .unwrap();
    let kept_del = Arc::new(AtomicUsize::new(0));
    let kd2 = Arc::clone(&kept_del);
    let (ckept, _) = rev_sd::scripted_kube_client(move |req| {
        if req.method == Method::DELETE {
            kd2.fetch_add(1, Ordering::SeqCst);
        }
        ok_status()
    });
    let kept_sub = sub_for(&db.pool, &st, ckept);
    let rev2 = view_uid(&r2.pod_name, "revoked-2");
    del_rev(&kept_sub, sid2, &r2, &rev2, ts2).await?;
    let stale_fence = (
        ((sid2, r2.generation, ts2), (None, None)),
        ((r2.pod_name.as_str(), "test", ""), &rev2),
    );
    kept_sub
        .fence_del_created(stale_fence, super::RevokedFinalizer::AbandonClaim)
        .await?;
    assert_eq!(kept_del.load(Ordering::SeqCst), 0);
    let (st2d, g2d, d2_cnt) = (st.clone(), r2.generation, Arc::new(AtomicUsize::new(0)));
    let d2c = Arc::clone(&d2_cnt);
    let (c2d, _) = rev_sd::scripted_kube_client_async(move |req| {
        let (st2d, d2c) = (st2d.clone(), Arc::clone(&d2c));
        async move {
            if req.method == Method::DELETE {
                let blocked = pin_uid_ip(&st2d, sid2, g2d, "revoked-2", Some("10.244.0.8"))
                    .await
                    .unwrap();
                assert!(st2d.active_execution_status(sid2).await.unwrap().is_some());
                assert!(blocked.is_none());
                if d2c.fetch_add(1, Ordering::SeqCst) == 0 {
                    return svc_unavail();
                }
            }
            not_found()
        }
    });
    let sub2d = sub_for_slow(&db.pool, &st, c2d);
    let disp = crate::store::PlacementRetryDisposition::RetryConverges;
    let meta_arg = (
        sid2,
        (g2d, (None, Some(ts2_next))),
        (Some("revoked-2"), Some("10.244.0.8"), None, None),
        (None, disp),
    );
    assert!(del_rev(&sub2d, sid2, &r2, &rev2, ts2_next).await.is_err());
    assert!(st.active_execution_status(sid2).await?.is_some());
    assert!(
        pin_uid_ip(&st, sid2, g2d, "revoked-2", Some("10.244.0.8"))
            .await?
            .is_none()
    );
    assert!(
        store_for(&db.pool)
            .persist_pod_meta(meta_arg)
            .await?
            .is_none()
    );
    del_rev(&sub2d, sid2, &r2, &rev2, ts2_next).await?;
    let (sid2b, r2b, ts2b) = seed_starting(&db.pool, &st).await?;
    set_lc(&db.pool, sid2b, "deleting").await?;
    let d2bc = Arc::new(AtomicUsize::new(0));
    let d2bc2 = Arc::clone(&d2bc);
    let (c2b, _) = rev_sd::scripted_kube_client(move |req| {
        if req.method == Method::DELETE && d2bc2.fetch_add(1, Ordering::SeqCst) == 0 {
            svc_unavail()
        } else {
            not_found()
        }
    });
    let sub2b = sub_for_slow(&db.pool, &st, c2b);
    let rev2b = view_uid(&r2b.pod_name, "revoked-2b");
    let stale_own = (
        Some(Uuid::now_v7()),
        Some(pplx_space_sandbox_model::SandboxActivationAttemptId::new()),
    );
    assert!(
        del_rev_own(&sub2b, sid2b, &r2b, &rev2b, ts2b, stale_own)
            .await
            .is_err()
    );
    assert!(st.is_revoked_pod(sid2b, r2b.generation, Some("revoked-2b")));
    assert_eq!(active_uid(&st, sid2b).await?.as_deref(), Some("revoked-2b"));
    del_rev_own(&sub2b, sid2b, &r2b, &rev2b, ts2b, stale_own).await?;
    assert!(st.active_execution_status(sid2b).await?.is_none());
    assert!(st.active_execution_status(sid2).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn redrive_claim_guard_skips_stale_claim_and_cleans_up_current_claim() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let st = store_for(&db.pool);
    let (sid3, rdel) = (SandboxId::new(), Arc::new(AtomicUsize::new(0)));
    insert_unplaced_k8s_sandbox(&db.pool, sid3, "starting").await?;
    let cl3 = st.ensure_active_execution_claim(sid3).await?;
    let (g3, a3) = (cl3.row.generation, cl3.row.activation_attempt_id);
    pin_uid(&st, sid3, g3, "pinned-u").await?;
    let ts3 = reset_claim(&st, sid3, g3, a3, None).await?.unwrap();
    let rd2 = Arc::clone(&rdel);
    let (rc, _) = rev_sd::scripted_kube_client(move |req| {
        if req.method == Method::DELETE {
            rd2.fetch_add(1, Ordering::SeqCst);
        }
        not_found()
    });
    let rsub = sub_for(&db.pool, &st, rc);
    let arm_guard = |ts| {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut g = RedriveClaimGuard::armed(&rsub.store, &rsub.k8s, sid3, &cl3, ts, None, a3);
        g.cleanup_done = Some(tx);
        (g, rx)
    };
    let (g_stale, s_rx) = arm_guard(ts3);
    pin_uid(&st, sid3, g3, "pinned-u2").await?;
    let ts3_new = reset_claim(&st, sid3, g3, a3, None).await?.unwrap();
    drop(g_stale);
    let _ = tokio::time::timeout(Duration::from_secs(5), s_rx).await?;
    assert_eq!(rdel.load(Ordering::SeqCst), 0);
    let cur_ts = st
        .active_execution_status(sid3)
        .await?
        .map(|r| r.updated_at);
    assert_eq!(cur_ts, Some(ts3_new));
    let (g_cur, c_rx) = arm_guard(ts3_new);
    drop(g_cur);
    let _ = tokio::time::timeout(Duration::from_secs(5), c_rx).await?;
    assert!(st.active_execution_status(sid3).await?.is_none());
    assert_eq!(rdel.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn redrive_cross_node_recorded_fences_predecessor_and_cleans_up_bad_ip_pod() -> TestResult {
    use crate::metrics::sandbox::restore::RedrivePath::{FreshCreate, Retry};
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let st = store_for(&db.pool);
    let sid4 = SandboxId::new();
    let del4 = Arc::new(AtomicUsize::new(0));
    let gets4 = Arc::new(AtomicUsize::new(0));
    insert_unplaced_k8s_sandbox(&db.pool, sid4, "restoring").await?;
    let sbx4 = Sandbox {
        id: sid4,
        ..rev_sd::test_sandbox_with_lifecycle("restoring")
    };
    let cl4 = st.ensure_active_execution_claim(sid4).await?;
    let (g4, a4) = (cl4.row.generation, cl4.row.activation_attempt_id);
    pin_uid(&st, sid4, g4, "pinned-u").await?;
    let (st4, pn4) = (st.clone(), cl4.row.pod_name.clone());
    let (d4, g4c) = (Arc::clone(&del4), Arc::clone(&gets4));
    let (c4, _) = rev_sd::scripted_kube_client_async(move |req| {
        let (st4, pn4) = (st4.clone(), pn4.clone());
        let (d4, g4c) = (Arc::clone(&d4), Arc::clone(&g4c));
        async move {
            match req.method {
                Method::GET if g4c.fetch_add(1, Ordering::SeqCst) == 0 => not_found(),
                Method::POST => {
                    reset_claim(&st4, sid4, g4, a4, Some("pinned-u"))
                        .await
                        .unwrap()
                        .unwrap();
                    rev_sd::pod_reply(&pod_with_uid(&pn4, "xnode-u"))
                }
                Method::GET => rev_sd::pod_reply(&pod_with_uid(&pn4, "xnode-u")),
                Method::DELETE => {
                    d4.fetch_add(1, Ordering::SeqCst);
                    ok_status()
                }
                _ => not_found(),
            }
        }
    });
    let r4 = redrive_xnode(
        &sub_for(&db.pool, &st, c4),
        FreshCreate,
        &sbx4,
        &cl4,
        "pinned-u",
    )
    .await?;
    let u4 = active_uid(&st, sid4).await?;
    let stale_reset = reset_claim(&st, sid4, g4, a4, Some("pinned-u")).await?;
    assert!(matches!(r4, RedriveOutcome::Redriven(_)) && del4.load(Ordering::SeqCst) == 0);
    assert_eq!((u4.as_deref(), stale_reset), (Some("xnode-u"), None));
    reset_claim(&st, sid4, g4, a4, None).await?.unwrap();
    let (pn4t, g4t) = (cl4.row.pod_name.clone(), Arc::new(AtomicUsize::new(0)));
    let (c4t, _) = rev_sd::scripted_kube_client(move |req| match req.method {
        Method::GET if g4t.fetch_add(1, Ordering::SeqCst) == 0 => not_found(),
        Method::POST => conflict_exists(),
        _ => rev_sd::pod_reply(&pod_ip(&pn4t, "term-u", "Failed", "10.244.0.77")),
    });
    let r4t = redrive_xnode(&sub_for(&db.pool, &st, c4t), Retry, &sbx4, &cl4, "pinned-u").await;
    assert!(matches!(r4t, Err(SubstrateError::Unavailable { .. })));
    assert!(st.active_execution_status(sid4).await?.is_none());
    let cl4 = st.ensure_active_execution_claim(sid4).await?;
    let (c4c, _) = rev_sd::scripted_kube_client(|req| {
        if req.method == Method::POST {
            conflict_exists()
        } else {
            not_found()
        }
    });
    let r4c = redrive_xnode(&sub_for(&db.pool, &st, c4c), Retry, &sbx4, &cl4, "pinned-u").await;
    assert!(matches!(r4c, Err(SubstrateError::Unavailable { .. })));
    assert!(st.active_execution_status(sid4).await?.is_none());
    let cl4 = st.ensure_active_execution_claim(sid4).await?;
    let (st4b, pl4b, g4b_gen) = (st.clone(), db.pool.clone(), cl4.row.generation);
    let (pn4b, g4b) = (cl4.row.pod_name.clone(), Arc::new(AtomicUsize::new(0)));
    let (c4b, _) = rev_sd::scripted_kube_client_async(move |req| {
        let (st4b, pl4b, pn4b, g4b) = (st4b.clone(), pl4b.clone(), pn4b.clone(), Arc::clone(&g4b));
        async move {
            match req.method {
                Method::GET if g4b.fetch_add(1, Ordering::SeqCst) == 0 => not_found(),
                Method::POST => {
                    pin_uid(&st4b, sid4, g4b_gen, "xnode-u2").await.unwrap();
                    set_lc(&pl4b, sid4, "started").await.unwrap();
                    conflict_exists()
                }
                _ => rev_sd::pod_reply(&pod_ip(&pn4b, "xnode-u2", "Running", "10.244.0.42")),
            }
        }
    });
    let r4b = redrive_xnode(&sub_for(&db.pool, &st, c4b), Retry, &sbx4, &cl4, "pinned-u").await?;
    assert!(matches!(
        r4b,
        RedriveOutcome::PodRetained { cross_node: true }
    ));
    let want_u2 = Some((Some("xnode-u2".into()), Some("10.244.0.42".into())));
    assert_eq!(active_uid_ip(&st, sid4).await?, want_u2);
    set_lc(&db.pool, sid4, "restoring").await?;
    clear_exec_ip(&db.pool, sid4).await?;
    let cl4e = st.ensure_active_execution_claim(sid4).await?;
    let (g4e, a4e) = (cl4e.row.generation, cl4e.row.activation_attempt_id);
    let (st4e, pn4e) = (st.clone(), cl4e.row.pod_name.clone());
    let (del4e, get4e) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (d4e, gc4e) = (Arc::clone(&del4e), Arc::clone(&get4e));
    let (c4e, _) = rev_sd::scripted_kube_client_async(move |req| {
        let (st4e, pn4e) = (st4e.clone(), pn4e.clone());
        let (d4e, gc4e) = (Arc::clone(&d4e), Arc::clone(&gc4e));
        async move {
            match req.method {
                Method::GET if gc4e.fetch_add(1, Ordering::SeqCst) == 0 => not_found(),
                Method::POST => {
                    pin_uid(&st4e, sid4, g4e, "xnode-err-ok").await.unwrap();
                    reset_claim(&st4e, sid4, g4e, a4e, Some("xnode-err-ok"))
                        .await
                        .unwrap()
                        .unwrap();
                    pin_uid_ip(&st4e, sid4, g4e, "xnode-err-ok", Some("10.244.0.50"))
                        .await
                        .unwrap();
                    rev_sd::pod_reply(&pod_ip(&pn4e, "xnode-err-ok", "Running", "10.244.0.61"))
                }
                Method::GET => svc_unavail(),
                Method::DELETE => {
                    d4e.fetch_add(1, Ordering::SeqCst);
                    ok_status()
                }
                _ => not_found(),
            }
        }
    });
    let sub4e = sub_for(&db.pool, &st, c4e);
    let r4e = redrive_xnode(&sub4e, Retry, &sbx4, &cl4e, "xnode-u2").await?;
    assert!(matches!(r4e, RedriveOutcome::Redriven(_)) && del4e.load(Ordering::SeqCst) == 0);
    clear_exec_ip(&db.pool, sid4).await?;
    let (st4f, pn4f, g4f) = (st.clone(), cl4e.row.pod_name.clone(), cl4e.row.generation);
    let (get4f, del4f) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (gc4f, d4f) = (Arc::clone(&get4f), Arc::clone(&del4f));
    let (c4f, _) = rev_sd::scripted_kube_client_async(move |req| {
        let (st4f, pn4f) = (st4f.clone(), pn4f.clone());
        let (gc4f, d4f) = (Arc::clone(&gc4f), Arc::clone(&d4f));
        async move {
            match req.method {
                Method::GET if gc4f.fetch_add(1, Ordering::SeqCst) == 0 => not_found(),
                Method::POST => {
                    rev_sd::pod_reply(&pod_ip(&pn4f, "xnode-badip", "Running", "not-an-ip"))
                }
                Method::DELETE => {
                    d4f.fetch_add(1, Ordering::SeqCst);
                    let blocked = pin_uid_ip(&st4f, sid4, g4f, "xnode-badip", Some("10.244.0.8"))
                        .await
                        .unwrap();
                    assert!(st4f.active_execution_status(sid4).await.unwrap().is_some());
                    assert!(blocked.is_none());
                    not_found()
                }
                _ => not_found(),
            }
        }
    });
    let sub4f = sub_for(&db.pool, &st, c4f);
    let r4f = redrive_xnode(&sub4f, Retry, &sbx4, &cl4e, "xnode-err-ok").await;
    let gone4f = st.active_execution_status(sid4).await?.is_none();
    assert!(r4f.is_err() && del4f.load(Ordering::SeqCst) == 1 && gone4f);
    Ok(())
}

#[tokio::test]
async fn revoked_cleanup_preserves_execution_when_restore_lease_changes_with_matching_uid()
-> TestResult {
    use pplx_space_sql_locator::sql;
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sid = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sid, "suspended").await?;
    let old_lease = rev_sd::claim_test_user_restore(&db.pool, sid, 60).await?;
    let st = store_for(&db.pool);
    let row = st.ensure_active_execution_row(sid).await?;
    let g = row.generation;
    let claim_ts = st
        .claim_active_execution_pod_materialization_at(sid, g, SandboxLifecycle::Restoring)
        .await?
        .expect("restore claim timestamp");

    let (pool_svc, st_peer, new_lease) = (db.pool.clone(), store_for(&db.pool), Uuid::now_v7());
    let seen_uid = Arc::new(Mutex::new(None));
    let seen_uid_svc = Arc::clone(&seen_uid);
    let (client, _) = rev_sd::scripted_kube_client_async(move |req| {
        let (pool_svc, st_peer, seen_uid) =
            (pool_svc.clone(), st_peer.clone(), Arc::clone(&seen_uid_svc));
        async move {
            if req.method == Method::DELETE {
                *seen_uid.lock().expect("uid mutex") = del_precond_uid(&req);
                let q = sql!("UPDATE sandboxes SET restore_lease_token = $2 WHERE id = $1");
                sqlx::query(q)
                    .bind(sid)
                    .bind(new_lease)
                    .execute(&pool_svc)
                    .await
                    .unwrap();
                pin_uid(&st_peer, sid, g, "revoked-lease-uid")
                    .await
                    .unwrap();
            }
            not_found()
        }
    });
    let sub = sub_for(&db.pool, &st, client);
    let pod_view = view_uid(&row.pod_name, "revoked-lease-uid");
    let old_own = (Some(old_lease), row.activation_attempt_id);
    del_rev_own(&sub, sid, &row, &pod_view, claim_ts, old_own).await?;

    let got_uid = seen_uid.lock().expect("uid mutex").clone();
    assert_eq!(got_uid.as_deref(), Some("revoked-lease-uid"));
    let q = sql!("SELECT restore_lease_token FROM sandboxes WHERE id = $1");
    let live_lease: Option<Uuid> = sqlx::query_scalar(q).bind(sid).fetch_one(&db.pool).await?;
    assert_eq!(live_lease, Some(new_lease));
    assert_eq!(
        active_uid(&st, sid).await?.as_deref(),
        Some("revoked-lease-uid")
    );
    set_lc(&db.pool, sid, "pausing").await?;
    let can_del = st.can_delete_revoked_pod((sid, g), "revoked-lease-uid", claim_ts, old_own);
    assert!(!can_del.await?);
    Ok(())
}
