use super::*;
use axum::{
    body::{Body, to_bytes},
    routing::any,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Notify;
use tower::ServiceExt;

fn request(method: Method) -> Request {
    Request::builder()
        .method(method)
        .uri("/work")
        .body(Body::empty())
        .unwrap()
}

fn protect(router: Router, slots: Arc<Semaphore>, gate_calls: Arc<AtomicUsize>) -> Router {
    router
        .layer(middleware::from_fn(recovery_gate))
        // An observation point immediately before the actual journal middleware.
        // If this is not entered, neither the journal nor handler can be reached.
        .layer(middleware::from_fn(move |request: Request, next: Next| {
            gate_calls.fetch_add(1, Ordering::SeqCst);
            async move { next.run(request).await }
        }))
        .layer(middleware::from_fn_with_state(slots, mutation_limit))
}

#[tokio::test]
async fn contract_reads_and_encoding_do_not_compete_with_transaction_mutations() {
    let calls = Arc::new(AtomicUsize::new(0));
    let router = protect(
        Router::new().fallback(|| async { StatusCode::OK }),
        Arc::new(Semaphore::new(0)),
        calls.clone(),
    );
    for path in ["/v1/read/contract", "/v1/encode/contract?format=hex"] {
        let request = Request::builder()
            .method(Method::POST)
            .uri(path)
            .body(Body::empty())
            .unwrap();
        assert!(!is_mutation(&request));
        assert_eq!(
            router.clone().oneshot(request).await.unwrap().status(),
            StatusCode::OK
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    for (method, path) in [
        (Method::POST, "/v1/write/contract"),
        (Method::POST, "/v1/write/transaction"),
        (Method::POST, "/v1/solana/transaction"),
        (Method::POST, "/v1/solana/sign/transaction"),
        (Method::POST, "/v1/sign/message"),
        (Method::POST, "/v1/transactions/id/cancel"),
        (Method::POST, "/v1/admin/queue/name/empty-idempotency-set"),
        (Method::POST, "/v1/read/contract/extra"),
        (Method::DELETE, "/v1/read/contract"),
    ] {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .body(Body::empty())
            .unwrap();
        assert!(
            is_mutation(&request),
            "unintended recovery exemption for {path}"
        );
        assert_eq!(
            router.clone().oneshot(request).await.unwrap().status(),
            StatusCode::TOO_MANY_REQUESTS
        );
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "saturated mutations reached the recovery gate"
    );
}

#[tokio::test]
async fn saturation_fails_before_journal_and_handler_while_get_bypasses_limit() {
    let slots = Arc::new(Semaphore::new(MAX_CONCURRENT_MUTATIONS));
    let gate_calls = Arc::new(AtomicUsize::new(0));
    let handler_calls = Arc::new(AtomicUsize::new(0));
    let handler = handler_calls.clone();
    let router = protect(
        Router::new().route(
            "/work",
            any(move || {
                handler.fetch_add(1, Ordering::SeqCst);
                async { "held response" }
            }),
        ),
        slots.clone(),
        gate_calls.clone(),
    );
    let mut held = Vec::new();
    for _ in 0..MAX_CONCURRENT_MUTATIONS {
        let response = router.clone().oneshot(request(Method::POST)).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        held.push(response);
    }
    assert_eq!(
        slots.available_permits(),
        0,
        "permits remain held by undrained response bodies"
    );
    let overflow = router.clone().oneshot(request(Method::POST)).await.unwrap();
    assert_eq!(overflow.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(overflow.headers()["retry-after"], "1");
    assert_eq!(gate_calls.load(Ordering::SeqCst), MAX_CONCURRENT_MUTATIONS);
    assert_eq!(
        handler_calls.load(Ordering::SeqCst),
        MAX_CONCURRENT_MUTATIONS
    );
    let health = router.clone().oneshot(request(Method::GET)).await.unwrap();
    assert_eq!(health.status(), StatusCode::OK);
    assert_eq!(slots.available_permits(), 0);
    drop(health);
    drop(held);
    assert_eq!(slots.available_permits(), MAX_CONCURRENT_MUTATIONS);
    let next = router.oneshot(request(Method::POST)).await.unwrap();
    assert_eq!(next.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(next.into_body(), 1024).await.unwrap(),
        "held response"
    );
    assert_eq!(slots.available_permits(), MAX_CONCURRENT_MUTATIONS);
}

#[tokio::test]
async fn cancelling_inflight_handler_releases_http_slot_without_queueing_overflow() {
    let slots = Arc::new(Semaphore::new(1));
    let gate_calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(Notify::new());
    let handler = entered.clone();
    let router = protect(
        Router::new().route(
            "/work",
            any(move || {
                let handler = handler.clone();
                async move {
                    handler.notify_one();
                    std::future::pending::<()>().await;
                    StatusCode::OK
                }
            }),
        ),
        slots.clone(),
        gate_calls.clone(),
    );
    let waiting = tokio::spawn(router.clone().oneshot(request(Method::POST)));
    tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    assert_eq!(slots.available_permits(), 0);
    let overflow = router.oneshot(request(Method::POST)).await.unwrap();
    assert_eq!(overflow.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(gate_calls.load(Ordering::SeqCst), 1);
    waiting.abort();
    assert!(waiting.await.unwrap_err().is_cancelled());
    assert_eq!(slots.available_permits(), 1);
}

#[tokio::test]
async fn public_health_saturation_and_client_cancellation_keep_fence_work_bounded() {
    let slots = Arc::new(Semaphore::new(MAX_CONCURRENT_HEALTH_CHECKS));
    let fence_calls = Arc::new(AtomicUsize::new(0));
    let finish = Arc::new(Semaphore::new(0));
    let router = Router::new().route(
        "/work",
        get({
            let slots = slots.clone();
            let fence_calls = fence_calls.clone();
            let finish = finish.clone();
            move || {
                let slots = slots.clone();
                let fence_calls = fence_calls.clone();
                let finish = finish.clone();
                async move {
                    bounded_recovery_health(slots, Duration::from_secs(60), async move {
                        fence_calls.fetch_add(1, Ordering::SeqCst);
                        finish.acquire().await.unwrap().forget();
                        Ok(())
                    })
                    .await
                }
            }
        }),
    );
    let mut admitted = Vec::new();
    for _ in 0..MAX_CONCURRENT_HEALTH_CHECKS {
        admitted.push(tokio::spawn(router.clone().oneshot(request(Method::GET))));
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        while fence_calls.load(Ordering::SeqCst) < MAX_CONCURRENT_HEALTH_CHECKS {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("admitted health checks did not enter the fence");
    for task in admitted {
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }
    // A disconnected probe must not cancel the underlying persistence/read
    // work and create an unlimited stream of detached SQLite operations.
    assert_eq!(slots.available_permits(), 0);
    let overflow =
        tokio::time::timeout(Duration::from_secs(2), router.oneshot(request(Method::GET)))
            .await
            .expect("saturated health probe queued behind a blocked fence")
            .unwrap();
    assert_eq!(overflow.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(overflow.headers()["retry-after"], "1");
    assert_eq!(
        fence_calls.load(Ordering::SeqCst),
        MAX_CONCURRENT_HEALTH_CHECKS
    );
    finish.add_permits(MAX_CONCURRENT_HEALTH_CHECKS);
    tokio::time::timeout(Duration::from_secs(2), async {
        while slots.available_permits() != MAX_CONCURRENT_HEALTH_CHECKS {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("completed checks failed to release their slots");
}

#[tokio::test]
async fn public_health_deadline_is_unknown_until_the_independent_fence_completes() {
    let slots = Arc::new(Semaphore::new(1));
    let finish = Arc::new(Semaphore::new(0));
    let failed_persistence_completed = Arc::new(AtomicUsize::new(0));
    let router = Router::new().route(
        "/work",
        get({
            let slots = slots.clone();
            let finish = finish.clone();
            let completed = failed_persistence_completed.clone();
            move || {
                let slots = slots.clone();
                let finish = finish.clone();
                let completed = completed.clone();
                async move {
                    bounded_recovery_health(slots, Duration::from_millis(10), async move {
                        finish.acquire().await.unwrap().forget();
                        completed.fetch_add(1, Ordering::SeqCst);
                        Err(engine_core::recovery::RecoveryError::Storage)
                    })
                    .await
                }
            }
        }),
    );
    let response =
        tokio::time::timeout(Duration::from_secs(2), router.oneshot(request(Method::GET)))
            .await
            .expect("health deadline failed to bound the HTTP response")
            .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024).await.unwrap()).unwrap();
    assert_eq!(body["status"], "unknown");
    assert_eq!(slots.available_permits(), 0);
    finish.add_permits(1);
    tokio::time::timeout(Duration::from_secs(2), async {
        while slots.available_permits() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed-out probe cancelled the independent fence");
    assert_eq!(failed_persistence_completed.load(Ordering::SeqCst), 1);
    for (result, expected_status, expected_state) in [
        (Ok(()), StatusCode::OK, "ok"),
        (
            Err(engine_core::recovery::RecoveryError::Busy),
            StatusCode::SERVICE_UNAVAILABLE,
            "busy",
        ),
        (
            Err(engine_core::recovery::RecoveryError::PublicationPending),
            StatusCode::SERVICE_UNAVAILABLE,
            "recovery_pending",
        ),
        (
            Err(engine_core::recovery::RecoveryError::Storage),
            StatusCode::SERVICE_UNAVAILABLE,
            "recovery_required",
        ),
    ] {
        let response =
            bounded_recovery_health(slots.clone(), Duration::from_secs(1), async move { result })
                .await;
        assert_eq!(response.status(), expected_status);
        if matches!(expected_state, "recovery_pending" | "busy") {
            assert_eq!(response.headers()["retry-after"], "1");
        }
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 1024).await.unwrap()).unwrap();
        assert_eq!(body["status"], expected_state);
        assert_eq!(slots.available_permits(), 1);
    }
}

#[tokio::test]
async fn mutation_gate_distinguishes_retryable_states_from_permanent_halts() {
    for (error, expected, retryable) in [
        (
            engine_core::recovery::RecoveryError::Busy,
            "RECOVERY_BUSY",
            true,
        ),
        (
            engine_core::recovery::RecoveryError::PublicationPending,
            "RECOVERY_PENDING",
            true,
        ),
        (
            engine_core::recovery::RecoveryError::RecoveryRequired("Redis checkpoint mismatch"),
            "RECOVERY_REQUIRED",
            false,
        ),
        (
            engine_core::recovery::RecoveryError::Storage,
            "RECOVERY_REQUIRED",
            false,
        ),
    ] {
        let response = recovery_gate_failure(error);
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers().contains_key("retry-after"), retryable);
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 1024).await.unwrap()).unwrap();
        assert_eq!(body["error"], expected);
        assert_eq!(body["retryable"].as_bool().unwrap_or(false), retryable);
    }
}

#[tokio::test]
async fn only_registered_pooled_submissions_share_the_reservation_fence_and_keep_pressure_limits() {
    let handler = || {
        any(|request: Request| async move {
            assert!(is_mutation(&request));
            if fenced_at_reservation(&request) {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            }
        })
    };
    let routes = Router::new().nest(
        "/v1",
        Router::new()
            .route("/pools/{pool}/evm", handler())
            .route("/pools/{pool}/solana", handler())
            .route("/pools/{pool}/evm/sign", handler())
            .route("/sign/message", handler()),
    );
    for (method, path, expected) in [
        (Method::POST, "/v1/pools/send/evm", StatusCode::ACCEPTED),
        (
            Method::POST,
            "/v1/pools/send/solana?x=1",
            StatusCode::ACCEPTED,
        ),
        (Method::PUT, "/v1/pools/send/evm", StatusCode::OK),
        (Method::POST, "/v1/pools/send/evm/sign", StatusCode::OK),
        (Method::POST, "/v1/sign/message", StatusCode::OK),
    ] {
        let req = || {
            Request::builder()
                .method(method.clone())
                .uri(path)
                .body(Body::empty())
                .unwrap()
        };
        assert_eq!(
            routes.clone().oneshot(req()).await.unwrap().status(),
            expected
        );
        let gate = Arc::new(AtomicUsize::new(0));
        let disabled = protect(routes.clone(), Arc::new(Semaphore::new(0)), gate.clone());
        assert_eq!(
            disabled.oneshot(req()).await.unwrap().status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        assert_eq!(gate.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn serving_task_is_joined_once_on_signal_or_unexpected_exit() {
    for abort in [false, true] {
        let mut server = EngineServer {
            app: Router::new(),
            handle: None,
            shutdown_tx: None,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        server.start(listener).unwrap();
        let other = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        assert_eq!(
            server.start(other).unwrap_err().kind(),
            std::io::ErrorKind::AlreadyExists
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(10), server.wait_for_exit())
                .await
                .is_err()
        );
        if abort {
            server.handle.as_ref().unwrap().abort();
            assert!(
                tokio::time::timeout(Duration::from_secs(2), server.wait_for_exit())
                    .await
                    .unwrap()
                    .is_err()
            );
        }
        tokio::time::timeout(Duration::from_secs(2), server.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert!(server.handle.is_none());
        assert!(server.shutdown_tx.is_none());
    }
}

#[tokio::test]
async fn only_the_registered_status_page_post_uses_the_page_limit() {
    let handler = || any(|| async { StatusCode::OK });
    let routes = Router::new().nest(
        "/v1",
        Router::new()
            .route("/pools/{pool}/statuses", handler())
            .route("/pools/{pool}/statuses/send", handler())
            .route("/pools/{pool}/evm", handler())
            .route("/pools/{pool}/solana", handler())
            .route(
                "/pools/{pool}/transactions/{id}/reconcile-solana",
                handler(),
            ),
    );
    let gate = Arc::new(AtomicUsize::new(0));
    let busy = protect(routes, Arc::new(Semaphore::new(0)), gate.clone());
    for (method, path, allowed) in [
        (Method::POST, "/v1/pools/pay/statuses?q=1", true),
        (Method::PUT, "/v1/pools/pay/statuses", false),
        (Method::POST, "/v1/pools/pay/statuses/send", false),
        (Method::POST, "/v1/pools/statuses/evm", false),
        (Method::POST, "/v1/pools/pay/solana", false),
        (
            Method::POST,
            "/v1/pools/pay/transactions/statuses/reconcile-solana",
            false,
        ),
    ] {
        let req = Request::builder()
            .method(method)
            .uri(path)
            .body(Body::empty())
            .unwrap();
        let expected = if allowed {
            StatusCode::OK
        } else {
            StatusCode::TOO_MANY_REQUESTS
        };
        assert_eq!(
            busy.clone().oneshot(req).await.unwrap().status(),
            expected,
            "{path}"
        );
    }
    assert_eq!(gate.load(Ordering::SeqCst), 1);
}
