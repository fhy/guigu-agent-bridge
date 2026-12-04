use super::*;
use crate::storage::recovery_eligibility::writer;

#[tokio::test]
async fn r143_start8_cancel_queued_writer_resolves_before_teardown() {
    let server = MockServer::start().await;
    let f = fixture(&server).await;
    let scope = f.owner.test_recovery_scope().unwrap();
    let held = writer::begin(&f.pool, Some(&scope)).await.unwrap();
    let before = preserved(&f.pool).await;
    let (stop, receiver) = tokio::sync::watch::channel(false);
    let release = async {
        tokio::time::sleep(Duration::from_millis(40)).await;
        stop.send_replace(true);
        tokio::time::sleep(Duration::from_millis(40)).await;
        held.rollback().await.unwrap();
    };
    let started = std::time::Instant::now();
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(f.sync.rebuild_state_cancellable(receiver), release)
    })
    .await
    .unwrap();
    assert!(!result.unwrap());
    assert!(f.sync.initial_response.lock().unwrap().is_none());
    assert_eq!(preserved(&f.pool).await, before);
    let state: String = sqlx::query_scalar(
        "SELECT state FROM matrix_component_leases WHERE component='MatrixSync'",
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(state, "expired");
    joined_stop(&f).await;
    eprintln!(
        "R143_START8 queued writer cancellation resolved+exact release+joined stop in {:?}",
        started.elapsed()
    );
    f.pool.close().await;
}

#[tokio::test]
async fn r143_start8_cancel_network_and_completion_race() {
    for early in [false, true] {
        let server = MockServer::start().await;
        let f = fixture(&server).await;
        page(&server, 1, 1, Duration::from_secs(5), false).await;
        let before = preserved(&f.pool).await;
        let (stop, receiver) = tokio::sync::watch::channel(early);
        let cancel = async {
            if !early {
                loop {
                    if server
                        .received_requests()
                        .await
                        .unwrap()
                        .iter()
                        .any(|r| r.url.path().ends_with("/messages"))
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            stop.send_replace(true);
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(f.sync.rebuild_state_cancellable(receiver), cancel)
        })
        .await
        .unwrap();
        assert!(!result.unwrap());
        assert!(f.sync.initial_response.lock().unwrap().is_none());
        assert_eq!(preserved(&f.pool).await, before);
        joined_stop(&f).await;
        let requests = server.received_requests().await.unwrap().len();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(server.received_requests().await.unwrap().len(), requests);
        eprintln!(
            "R143_START8 cancelled network/precompleted={early}, no response handover, exact release, joined, no detached requests"
        );
        f.pool.close().await;
    }
}

#[tokio::test]
async fn r143_start8_cancel_inflight_renewal_and_fence_refusal() {
    for drift in [false, true] {
        let server = MockServer::start().await;
        let f = fixture(&server).await;
        let scope = f.owner.test_recovery_scope().unwrap();
        let (stop, mut receiver) = tokio::sync::watch::channel(false);
        let binding = f.sync.recovery.as_ref().unwrap();
        let (polled, work_started) = tokio::sync::oneshot::channel();
        let work = async {
            let _ = polled.send(());
            std::future::pending::<Result<(), Failure>>().await
        };
        let cancellation = async {
            work_started.await.unwrap();
            let mut held = writer::begin(&f.pool, Some(&scope)).await.unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
            stop.send_replace(true);
            if drift {
                sqlx::query(
                    "UPDATE matrix_component_leases SET epoch=epoch+1 WHERE component='MatrixSync'",
                )
                .execute(&mut *held)
                .await
                .unwrap();
                held.commit().await.unwrap();
            } else {
                held.rollback().await.unwrap();
            }
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::join!(
                guarded_with_period(binding, work, &mut receiver, Duration::from_millis(50)),
                cancellation
            )
        })
        .await
        .unwrap();
        if drift {
            assert!(matches!(result, Guarded::Lost(_)));
            assert!(
                MatrixSyncLease::new(binding.clone())
                    .release()
                    .await
                    .is_err()
            );
            assert_eq!(
                sqlx::query_scalar::<_, String>(
                    "SELECT state FROM matrix_component_leases WHERE component='MatrixSync'"
                )
                .fetch_one(&f.pool)
                .await
                .unwrap(),
                "active"
            );
        } else {
            assert!(matches!(result, Guarded::Cancelled));
            MatrixSyncLease::new(binding.clone())
                .release()
                .await
                .unwrap();
            joined_stop(&f).await;
        }
        eprintln!("R143_START8 in-flight renewal joined; drift={drift}; no false release");
        f.pool.close().await;
    }
}
