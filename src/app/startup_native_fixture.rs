//! Disposable native pair and real loopback Matrix ingress, following C1's fixture.
use super::*;
use matrix_sdk::{
    Client, SessionMeta, SessionTokens, authentication::matrix::MatrixSession, config::SyncSettings,
};
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path_regex},
};

#[derive(Clone)]
pub(super) struct Stream(pub Arc<Mutex<(String, Vec<serde_json::Value>)>>);
impl wiremock::Respond for Stream {
    fn respond(&self, request: &wiremock::Request) -> ResponseTemplate {
        let state = self.0.lock().unwrap();
        let since = request
            .url
            .query_pairs()
            .find(|(k, _)| k == "since")
            .map(|(_, v)| v.into_owned());
        let events = if since.as_deref() == Some(&state.0) {
            vec![]
        } else {
            state.1.clone()
        };
        ResponseTemplate::new(200).set_delay(Duration::from_millis(200)).set_body_json(json!({
            "next_batch":state.0,"rooms":{"join":{"!room:example.test":{"timeline":{"events":events,"limited":false},"state":{"events":[
                {"type":"m.room.create","state_key":"","content":{"creator":"@bridge:example.test","room_version":"10"},"sender":"@bridge:example.test","event_id":"$create","origin_server_ts":1},
                {"type":"m.room.member","state_key":"@bridge:example.test","content":{"membership":"join"},"sender":"@bridge:example.test","event_id":"$member","origin_server_ts":1}
            ]}}}}}))
    }
}

pub(super) fn config(f: &Fixture, server: &str) -> Config {
    let mut c = f.config.clone();
    let m = &mut c.transports.matrix;
    m.enabled = true;
    m.homeserver = server.into();
    m.user_id = "@bridge:example.test".into();
    m.device_id = "R144".into();
    m.device_trusted = true;
    m.access_token = crate::config::SecretString::new("synthetic-no-network-token".into());
    m.crypto_store_path = Some(f.root.path().join("crypto"));
    m.monitor_room = "!room:example.test".into();
    m.allowed_users = vec!["@user:example.test".into()];
    m.routes
        .rooms
        .insert("!room:example.test".into(), "worker".into());
    c
}

pub(super) async fn server(f: &Fixture) -> (MockServer, Stream) {
    use std::os::unix::fs::PermissionsExt;
    for name in ["crypto", "sessions"] {
        let p = f.root.path().join(name);
        std::fs::create_dir_all(&p).unwrap();
        std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let server = MockServer::start().await;
    for (path, body) in [
        ("versions", json!({"versions":["v1.1"]})),
        (
            "v3/account/whoami",
            json!({"user_id":"@bridge:example.test","device_id":"R144","is_guest":false}),
        ),
    ] {
        Mock::given(method("GET"))
            .and(path_regex(format!("/_matrix/client/{path}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
    }
    // Model the server's durable device directory, including subsequent uploads.
    // Freezing the first upload returned stale keys after a cancelled SDK startup.
    let keys = Arc::new(Mutex::new(serde_json::Value::Null));
    let uploaded = keys.clone();
    Mock::given(method("POST"))
        .and(path_regex("/_matrix/client/.*/keys/upload"))
        .respond_with(move |request: &wiremock::Request| {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            if body["device_keys"].is_object() {
                *uploaded.lock().unwrap() = body["device_keys"].clone();
            }
            ResponseTemplate::new(200).set_body_json(json!({"one_time_key_counts":{}}))
        })
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path_regex("/_matrix/client/.*/keys/query"))
        .respond_with(move |_: &wiremock::Request| {
            ResponseTemplate::new(200).set_body_json(json!({"failures":{},"device_keys":{"@bridge:example.test":{"R144":keys.lock().unwrap().clone()}}}))
        }).mount(&server).await;
    let stream = Stream(Arc::new(Mutex::new(("B".into(), vec![]))));
    Mock::given(method("GET"))
        .and(path_regex("/_matrix/client/.*/sync"))
        .respond_with(stream.clone())
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path_regex(
            "/_matrix/client/.*/rooms/.*/state/m.room.encryption",
        ))
        .respond_with(
            ResponseTemplate::new(404)
                .set_body_json(json!({"errcode":"M_NOT_FOUND","error":"unencrypted fixture"})),
        )
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path_regex(
            "/_matrix/client/.*/rooms/.*/send/m.room.message/.*",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"event_id":"$sent"})))
        .mount(&server)
        .await;
    seed_device(f, &server).await;
    (server, stream)
}

async fn seed_device(f: &Fixture, server: &MockServer) {
    drop(
        crate::matrix::MatrixClient::restore(&config(f, &server.uri()).transports.matrix)
            .await
            .unwrap(),
    );
    let client = Client::builder()
        .homeserver_url(server.uri())
        .sqlite_store(f.root.path().join("crypto"), None)
        .build()
        .await
        .unwrap();
    client
        .restore_session(MatrixSession {
            meta: SessionMeta {
                user_id: "@bridge:example.test".parse().unwrap(),
                device_id: "R144".into(),
            },
            tokens: SessionTokens {
                access_token: "synthetic-no-network-token".into(),
                refresh_token: None,
            },
        })
        .await
        .unwrap();
    client.sync_once(SyncSettings::new()).await.unwrap();
    client
        .encryption()
        .wait_for_e2ee_initialization_tasks()
        .await;
}

pub(super) async fn start(f: &Fixture, server: &MockServer) -> AppRuntime {
    let capture = crate::test_diagnostics::Capture::default();
    use tracing::instrument::WithSubscriber;
    let result = Box::pin(AppRuntime::start_config_inner(
        f.path.clone(),
        config(f, &server.uri()),
        Arc::new(crate::a2a::NoFault),
        WorkerTime::default(),
        StartupControl::default(),
    ))
    .with_subscriber(capture.subscriber())
    .await;
    if result.is_err() {
        eprintln!(
            "R143_START8 restart failed: {:?}\n{}",
            result.as_ref().err(),
            capture.output()
        );
        for request in server.received_requests().await.unwrap() {
            eprintln!("fixture request: {} {}", request.method, request.url);
        }
    }
    let runtime = result.unwrap();
    let ready = tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let state = runtime.health_state().snapshot().await;
            if state.readiness == crate::runtime::Readiness::Ready {
                return true;
            }
            if state.readiness == crate::runtime::Readiness::RecoveryBlocked {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or(false);
    if !ready {
        let diagnostic = runtime.health_state().snapshot().await;
        let cleanup = runtime.shutdown().await;
        panic!(
            "native runtime not ready: {:?}, cleanup={cleanup:?}",
            diagnostic.diagnostic
        );
    }
    runtime
}

pub(super) async fn work(runtime: &AppRuntime, server: &MockServer, stream: &Stream, label: &str) {
    *stream.0.lock().unwrap() = (
        label.into(),
        vec![
            json!({"type":"m.room.message","event_id":format!("$r144-{label}"),"sender":"@user:example.test","origin_server_ts":42,"content":{"msgtype":"m.text","body":"complete one task"}}),
        ],
    );
    tokio::time::timeout(Duration::from_secs(45),async {
        loop {
            let pool=runtime.pool.as_ref().unwrap();
            let pending:i64=sqlx::query_scalar("SELECT (SELECT count(*) FROM acp_output_sets WHERE state!='cleaned')+(SELECT count(*) FROM workspace_claims)+(SELECT count(*) FROM projection_outbox WHERE state IN ('pending','sending'))").fetch_one(pool).await.unwrap();
            let count=server.received_requests().await.unwrap().into_iter().filter(|r| {
                if !r.url.path().contains("/send/m.room.message/") { return false; }
                let value:serde_json::Value=serde_json::from_slice(&r.body).unwrap();
                value["m.relates_to"]["m.in_reply_to"]["event_id"]==format!("$r144-{label}") && value["body"].as_str().is_some_and(|s|s.contains("Hello, world"))
            }).count();
            assert!(count<=1);
            if count==1 && pending==0 {break;}
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.expect("one terminal reply and clean outputs");
}
