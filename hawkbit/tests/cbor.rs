// Copyright 2026, Liebherr Digital Development Center GmbH.
// SPDX-License-Identifier: MIT OR Apache-2.0

#![cfg(feature = "cbor")]

use std::collections::HashMap;
use std::path::PathBuf;

use hawkbit::ddi::{
    Client, ClientAuthorization, ConfirmationResponse, ContentType, Error, Execution, Finished,
    MaintenanceWindow, Mode, Progress, Type,
};
use hawkbit_mock::ddi::{
    ChunkProtocol, Deployment, DeploymentBuilder, Server, ServerBuilder, Target,
};
use httpmock::Method::{GET, POST};
use httpmock::MockServer;
use serde_json::{json, Value};
use tempdir::TempDir;

fn init() {
    let _ = env_logger::builder().is_test(true).try_init();
}

fn add_target(server: &Server, name: &str) -> (Client, Target) {
    let target = server.add_target(name);

    let client = Client::new(
        &server.base_url(),
        &server.tenant,
        &target.name,
        target.client_auth.clone(),
        None,
        None,
        None,
        ContentType::Cbor,
    )
    .expect("DDI creation failed");

    (client, target)
}

fn deployment(needs_confirmation: bool) -> Deployment {
    let artifacts = vec![(
        PathBuf::from("tests/data/test.txt"),
        "5eb63bbbe01eeed093cb22bb8f5acdc3",
        "2aae6c35c94fcfb415dbe95f408b9ce91ee846ed",
        "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9",
    )];

    DeploymentBuilder::new("10", Type::Forced, Type::Attempt)
        .confirmation_required(needs_confirmation)
        .maintenance_window(MaintenanceWindow::Available)
        .chunk_with_metadata(
            ChunkProtocol::BOTH,
            "app",
            "1.0",
            "some-chunk",
            artifacts,
            vec![("key1".to_string(), "value1".to_string())],
        )
        .build()
}

fn cbor(value: &Value) -> Vec<u8> {
    let mut buf = Vec::new();
    ciborium::into_writer(value, &mut buf).unwrap();
    buf
}

fn raw_client(server: &MockServer, content_type: ContentType) -> Client {
    Client::new(
        &server.base_url(),
        "DEFAULT",
        "Target1",
        ClientAuthorization::None,
        None,
        None,
        None,
        content_type,
    )
    .expect("DDI creation failed")
}

#[tokio::test]
async fn upload_config() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.request_config(json!({"mode": "merge", "data": {"awesome": "true"}}));

    let reply = client.poll().await.expect("poll failed");
    assert_eq!(
        reply.polling_sleep().unwrap(),
        Some(std::time::Duration::from_secs(60))
    );
    let request = reply
        .config_data_request()
        .expect("missing config data request");
    request
        .upload(
            Some(Mode::Merge),
            HashMap::from([("awesome".to_string(), "true".to_string())]),
        )
        .await
        .expect("upload config failed");

    assert_eq!(target.poll_hits(), 1);
    assert_eq!(target.config_data_hits(), 1);
}

#[tokio::test]
async fn deployment_and_feedback() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.push_deployment(deployment(false));

    let reply = client.poll().await.expect("poll failed");
    let update = reply.update().expect("missing update");
    let update = update.fetch().await.expect("failed to fetch update info");
    assert_eq!(target.deployment_hits(), 1);
    assert_eq!(update.action_id(), "10");
    assert_eq!(update.download_type(), Some(Type::Forced));
    assert_eq!(update.update_type(), Some(Type::Attempt));
    assert_eq!(
        update.maintenance_window(),
        Some(MaintenanceWindow::Available)
    );

    let chunk = update.chunks().next().expect("missing chunk");
    assert_eq!(chunk.part(), "app");
    assert_eq!(chunk.metadata().collect::<Vec<_>>(), [("key1", "value1")]);
    let artifact = chunk.artifacts().next().expect("missing artifact");
    assert_eq!(artifact.filename(), "test.txt");
    assert_eq!(artifact.size(), Some(11));

    // artifacts are not DDI documents and are downloaded as they are
    let out_dir = TempDir::new("test-hawkbitrs").expect("Failed to create temp dir");
    let downloaded = update
        .download(out_dir.path())
        .await
        .expect("Failed to download update");
    assert_eq!(downloaded.len(), 1);
    assert_eq!(
        std::fs::read_to_string(downloaded[0].file()).unwrap(),
        "hello world"
    );

    let mut mock = target.expect_deployment_feedback(
        "10",
        Execution::Closed,
        Finished::Success,
        Some(json!({"cnt": 2, "of": 5})),
        Some(200),
        vec!["Done"],
    );
    update
        .send_feedback_with_progress(
            Execution::Closed,
            Finished::Success,
            Progress {
                cnt: 2,
                of: Some(5),
            },
            Some(200),
            vec!["Done"],
        )
        .await
        .expect("Failed to send feedback");
    assert_eq!(mock.calls(), 1);
    mock.delete();
}

#[tokio::test]
async fn confirmation() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.push_deployment(deployment(true));

    let reply = client.poll().await.expect("poll failed");
    let request = reply
        .confirmation_base()
        .expect("missing confirmation request");
    let info = request
        .update_info()
        .await
        .expect("failed to fetch confirmation info");
    assert_eq!(info.action_id(), "10");
    assert_eq!(info.download_type(), Some(Type::Forced));
    assert_eq!(info.chunks().count(), 1);

    let mut mock = target.expect_confirmation_feedback(
        "10",
        Some(200),
        ConfirmationResponse::Confirmed,
        vec!["Update accepted"],
    );
    request
        .confirm(Some(200), vec!["Update accepted"])
        .await
        .expect("Failed to send feedback");
    assert_eq!(mock.calls(), 1);
    mock.delete();
}

#[tokio::test]
async fn cancel_action() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.cancel_action("10");

    let reply = client.poll().await.expect("poll failed");
    let cancel_action = reply.cancel_action().expect("missing cancel action");
    let info = cancel_action
        .fetch()
        .await
        .expect("failed to fetch cancel action");
    assert_eq!(info.stop_id(), "10");
    assert_eq!(info.action_id(), Some("10"));

    let mut mock = target.expect_cancel_feedback(
        "10",
        Execution::Closed,
        Finished::Success,
        None,
        vec!["Cancelled"],
    );
    cancel_action
        .send_cancel_success(None, vec!["Cancelled"])
        .await
        .expect("Failed to send feedback");
    assert_eq!(mock.calls(), 1);
    mock.delete();
}

#[tokio::test]
async fn cbor_on_the_wire() {
    init();

    let server = MockServer::start();
    let controller = "/DEFAULT/controller/v1/Target1";
    let deployment_url = server.url(format!("{}/deploymentBase/10", controller));

    // The reply is only sent to clients asking for CBOR
    let poll = server.mock(|when, then| {
        when.method(GET)
            .path(controller)
            .header("Accept", "application/cbor");
        then.status(200)
            .header("Content-Type", "application/cbor")
            .body(cbor(&json!({
                "config": {"polling": {"sleep": "00:02:00"}},
                "_links": {"deploymentBase": {"href": deployment_url}}
            })));
    });
    let client = raw_client(&server, ContentType::Cbor);
    let reply = client.poll().await.expect("poll failed");
    poll.assert();
    assert_eq!(
        reply.polling_sleep().unwrap(),
        Some(std::time::Duration::from_secs(120))
    );

    // The deployment contains artifact links, which are parsed from CBOR maps
    let download_url = server.url("/download/test.txt");
    server.mock(|when, then| {
        when.method(GET)
            .path(format!("{}/deploymentBase/10", controller))
            .header("Accept", "application/cbor");
        then.status(200)
            .header("Content-Type", "application/cbor")
            .body(cbor(&json!({
                "id": "10",
                "deployment": {
                    "download": "forced",
                    "update": "forced",
                    "chunks": [{
                        "part": "os",
                        "name": "chunk",
                        "version": "1",
                        "artifacts": [{
                            "filename": "test.txt",
                            "size": 11,
                            "hashes": {"md5": "5EB63BBBE01EEED093CB22BB8F5ACDC3"},
                            "_links": {"download": {"href": download_url}}
                        }]
                    }]
                }
            })));
    });
    let update = reply
        .update()
        .expect("missing update")
        .fetch()
        .await
        .expect("failed to fetch update info");
    let artifact_server = server.mock(|when, then| {
        when.method(GET).path("/download/test.txt");
        then.status(200).body("hello world");
    });
    let chunk = update.chunks().next().unwrap();
    let artifact = chunk.artifacts().next().unwrap();
    assert_eq!(artifact.size(), Some(11));
    let out_dir = TempDir::new("test-hawkbitrs").expect("Failed to create temp dir");
    artifact
        .download(out_dir.path())
        .await
        .expect("download failed");
    // artifacts are requested without asking for CBOR
    assert_eq!(artifact_server.calls(), 1);

    // Feedback is sent as CBOR
    let feedback = server.mock(|when, then| {
        when.method(POST)
            .path(format!("{}/deploymentBase/10/feedback", controller))
            .header("Content-Type", "application/cbor")
            .is_true(|request| {
                let body: Value = ciborium::from_reader(request.body_ref()).unwrap_or_default();
                body["status"]["execution"] == "proceeding"
                    && body["status"]["result"]["finished"] == "none"
                    && body["status"]["code"] == 100
                    && body["status"]["details"] == json!(["working"])
                    && body["timestamp"].is_u64()
            });
        then.status(200);
    });
    update
        .send_feedback(
            Execution::Proceeding,
            Finished::None,
            Some(100),
            vec!["working"],
        )
        .await
        .expect("Failed to send feedback");
    feedback.assert();
}

#[tokio::test]
async fn replies_are_decoded_by_content_type() {
    init();

    // A server ignoring the Accept header replies with JSON to a client asking for CBOR
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/DEFAULT/controller/v1/Target1");
        then.status(200)
            .header("Content-Type", "application/json")
            .json_body(json!({"config": {"polling": {"sleep": "00:03:00"}}}));
    });

    let reply = raw_client(&server, ContentType::Cbor)
        .poll()
        .await
        .expect("poll failed");
    assert_eq!(
        reply.polling_sleep().unwrap(),
        Some(std::time::Duration::from_secs(180))
    );
}

#[tokio::test]
async fn cbor_server_errors() {
    init();

    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/DEFAULT/controller/v1/Target1");
        then.status(404)
            .header("Content-Type", "application/cbor")
            .body(cbor(&json!({
                "exceptionClass": "org.eclipse.hawkbit.repository.exception.EntityNotFoundException",
                "errorCode": "hawkbit.server.error.repo.entitiyNotFound",
                "message": "Target not found.",
                "info": {"type": "Target"}
            })));
    });

    let err = raw_client(&server, ContentType::Cbor)
        .poll()
        .await
        .expect_err("poll should fail");
    assert_eq!(
        err.to_string(),
        "Server replied with 404 Not Found: Target not found. (hawkbit.server.error.repo.entitiyNotFound)"
    );
    let e = match err {
        Error::Server(e) => *e,
        other => panic!("expected a server error, got {:?}", other),
    };
    assert_eq!(e.status().as_u16(), 404);
    assert_eq!(e.info().unwrap().info().unwrap()["type"], "Target");

    // a CBOR reply that is not valid
    let server = MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/DEFAULT/controller/v1/Target1");
        then.status(200)
            .header("Content-Type", "application/cbor")
            .body(vec![0xff, 0xff]);
    });
    let err = raw_client(&server, ContentType::Cbor)
        .poll()
        .await
        .expect_err("poll should fail");
    assert!(matches!(err, Error::Cbor(_)), "{:?}", err);
}
