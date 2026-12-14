// Copyright 2026, Liebherr Digital Development Center GmbH.
// SPDX-License-Identifier: MIT OR Apache-2.0

#![cfg(feature = "websocket")]

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use assert_matches::assert_matches;
use hawkbit::ddi::{
    Client, ConfirmationResponse, Error, Execution, Finished, MaintenanceWindow, Mode, Progress,
    ServerEvent, Type, WebsocketError,
};
use hawkbit_mock::ddi::{
    ChunkProtocol, Deployment, DeploymentBuilder, Server, ServerBuilder, Target,
};
use serde_json::{json, Value};
use tempdir::TempDir;
use tokio::time::{sleep, timeout};

fn init() {
    let _ = env_logger::builder().is_test(true).try_init();
}

fn add_target(server: &Server, name: &str) -> (Client, Target) {
    let target = server.add_target(name);
    target.enable_websocket();

    let client = Client::builder(&server.base_url(), &server.tenant, &target.name)
        .authorization(target.client_auth.clone())
        .build()
        .expect("DDI creation failed");

    (client, target)
}

fn get_deployment(needs_confirmation: bool) -> Deployment {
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

async fn next_event(client: &Client) -> ServerEvent {
    timeout(Duration::from_secs(5), client.wait_for_update())
        .await
        .expect("timeout waiting for an event")
        .expect("wait_for_update failed")
}

async fn wait_for(mut condition: impl FnMut() -> bool) {
    for _ in 0..500 {
        if condition() {
            return;
        }
        sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not reached in time");
}

#[tokio::test]
async fn no_stream_link() {
    init();

    let server = ServerBuilder::default().build();
    let target = server.add_target("Target1");
    let client = Client::builder(&server.base_url(), &server.tenant, &target.name)
        .authorization(target.client_auth.clone())
        .build()
        .expect("DDI creation failed");

    assert_matches!(
        client.wait_for_update().await,
        Err(Error::Websocket(WebsocketError::NoStream))
    );
}

#[tokio::test]
async fn deployment() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.ws_push_deployment(get_deployment(false));

    let ServerEvent::Update(update) = next_event(&client).await else {
        panic!("expected an update");
    };
    let update = update.fetch().await.expect("failed to fetch update info");
    // the details came with the push
    assert_eq!(target.deployment_hits(), 0);
    assert_eq!(update.action_id(), "10");
    assert_eq!(update.download_type(), Some(Type::Forced));
    assert_eq!(update.update_type(), Some(Type::Attempt));
    assert_eq!(
        update.maintenance_window(),
        Some(MaintenanceWindow::Available)
    );

    // artifacts are still downloaded over HTTP
    let out_dir = TempDir::new("test-hawkbitrs").expect("Failed to create temp dir");
    let artifacts = update
        .download(out_dir.path())
        .await
        .expect("Failed to download update");
    assert_eq!(artifacts.len(), 1);
    assert!(artifacts[0].file().exists());

    update
        .send_feedback(Execution::Proceeding, Finished::None, None, vec!["Working"])
        .await
        .expect("feedback failed");
    update
        .send_feedback_with_progress(
            Execution::Closed,
            Finished::Success,
            Progress {
                cnt: 1,
                of: Some(1),
            },
            None,
            vec![],
        )
        .await
        .expect("feedback failed");

    wait_for(|| target.ws_received().len() == 2).await;
    let received = target.ws_received();

    assert_eq!(received[0]["type"], "feedback");
    assert_eq!(received[0]["seq"], 1);
    assert_eq!(received[0]["action"], "10");
    assert_eq!(received[0]["body"]["status"]["execution"], "proceeding");
    assert_eq!(received[0]["body"]["status"]["result"]["finished"], "none");
    assert_eq!(received[0]["body"]["status"]["details"], json!(["Working"]));
    assert!(received[0]["body"]["timestamp"].as_u64().unwrap() > 0);
    assert!(received[0]["body"].get("id").is_none());

    assert_eq!(received[1]["seq"], 2);
    assert_eq!(received[1]["body"]["status"]["execution"], "closed");
    assert_eq!(
        received[1]["body"]["status"]["result"]["progress"],
        json!({"cnt": 1, "of": 1})
    );
}

#[tokio::test]
async fn confirmation() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.ws_push_deployment(get_deployment(true));

    let ServerEvent::Confirmation(confirmation) = next_event(&client).await else {
        panic!("expected a confirmation");
    };
    assert_eq!(target.confirmation_hits(), 0);
    assert_eq!(
        confirmation.metadata().await.expect("no metadata"),
        vec![("key1".to_string(), "value1".to_string())]
    );
    assert_eq!(
        confirmation
            .update_info()
            .await
            .expect("no update info")
            .action_id(),
        "10"
    );

    confirmation
        .confirm(None, vec![])
        .await
        .expect("confirm failed");

    wait_for(|| !target.ws_received().is_empty()).await;
    let received = target.ws_received();
    assert_eq!(received[0]["type"], "confirmationFeedback");
    assert_eq!(received[0]["action"], "10");
    // config is the first server message, the confirmation the second
    assert_eq!(received[0]["ref"], 2);
    assert_eq!(
        received[0]["body"]["confirmation"],
        json!(ConfirmationResponse::Confirmed)
    );

    // the server then makes the deployment available
    target.ws_push_deployment(get_deployment(false));
    assert_matches!(next_event(&client).await, ServerEvent::Update(_));
}

#[tokio::test]
async fn decline_confirmation() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.ws_push_deployment(get_deployment(true));

    let ServerEvent::Confirmation(confirmation) = next_event(&client).await else {
        panic!("expected a confirmation");
    };
    confirmation
        .decline(Some(-1), vec![])
        .await
        .expect("decline failed");

    wait_for(|| !target.ws_received().is_empty()).await;
    let received = target.ws_received();
    assert_eq!(received[0]["body"]["confirmation"], "denied");
    assert_eq!(received[0]["body"]["code"], -1);
}

#[tokio::test]
async fn cancel_action() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.ws_push_cancel("11", "10");

    let ServerEvent::Cancel(cancel) = next_event(&client).await else {
        panic!("expected a cancel action");
    };
    assert_eq!(cancel.fetch().await.expect("no info").stop_id(), "10");

    cancel
        .send_cancel_success(None, vec!["Cancelled"])
        .await
        .expect("feedback failed");

    wait_for(|| !target.ws_received().is_empty()).await;
    let received = target.ws_received();
    assert_eq!(received[0]["type"], "cancelFeedback");
    // addressed to the cancel action, not to the stopped one
    assert_eq!(received[0]["action"], "11");
    assert_eq!(received[0]["ref"], 2);
    assert_eq!(received[0]["body"]["status"]["execution"], "closed");
    assert_eq!(
        received[0]["body"]["status"]["result"]["finished"],
        "success"
    );
}

#[tokio::test]
async fn config_data() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.ws_request_config();

    let ServerEvent::ConfigRequest(request) = next_event(&client).await else {
        panic!("expected a config request");
    };
    request
        .upload(
            Some(Mode::Merge),
            HashMap::from([("awesome".to_string(), "true".to_string())]),
        )
        .await
        .expect("upload failed");

    wait_for(|| !target.ws_received().is_empty()).await;
    let received = target.ws_received();
    assert_eq!(received[0]["type"], "configData");
    assert_eq!(received[0]["ref"], 2);
    assert_eq!(
        received[0]["body"],
        json!({"mode": "merge", "data": {"awesome": "true"}})
    );
}

#[tokio::test]
async fn reconnect_replays_unacknowledged_feedback() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.ws_push_deployment(get_deployment(false));

    let ServerEvent::Update(update) = next_event(&client).await else {
        panic!("expected an update");
    };
    let update = update.fetch().await.expect("failed to fetch update info");
    update
        .send_feedback(Execution::Proceeding, Finished::None, None, vec![])
        .await
        .expect("feedback failed");
    wait_for(|| target.ws_received().len() == 1).await;
    assert_eq!(target.ws_connections(), 1);

    // the server did not acknowledge the feedback with a pong yet
    target.ws_close(1011);
    assert_matches!(
        timeout(Duration::from_secs(5), client.wait_for_update())
            .await
            .expect("timeout"),
        Err(Error::Websocket(WebsocketError::StreamClosed(Some(1011))))
    );

    // a new connection gets the snapshot again and replays the feedback
    assert_matches!(next_event(&client).await, ServerEvent::Update(_));
    assert_eq!(target.ws_connections(), 2);
    wait_for(|| target.ws_duplicates() == 1).await;
    assert_eq!(target.ws_received().len(), 1);

    // an end of action feedback is acknowledged right away
    update
        .send_feedback(Execution::Closed, Finished::Success, None, vec![])
        .await
        .expect("feedback failed");
    wait_for(|| target.ws_received().len() == 2).await;
    // give the pong time to arrive
    sleep(Duration::from_millis(200)).await;

    target.ws_close(1011);
    assert_matches!(
        timeout(Duration::from_secs(5), client.wait_for_update())
            .await
            .expect("timeout"),
        Err(Error::Websocket(WebsocketError::StreamClosed(Some(1011))))
    );
    assert_matches!(next_event(&client).await, ServerEvent::Update(_));
    assert_eq!(target.ws_connections(), 3);

    // nothing left to replay
    sleep(Duration::from_millis(200)).await;
    assert_eq!(target.ws_duplicates(), 1);
    let received: Vec<Value> = target.ws_received();
    assert_eq!(received.len(), 2);
}
