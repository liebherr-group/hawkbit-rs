// Copyright 2026, Liebherr Digital Development Center GmbH.
// SPDX-License-Identifier: MIT OR Apache-2.0

#![cfg(feature = "ddi-ext")]

use std::path::PathBuf;
use std::time::Duration;

#[cfg(feature = "cbor")]
use hawkbit::ddi::ContentType;
use hawkbit::ddi::{Client, Error, ServerEvent, Type, Update, WebsocketError};
use hawkbit_mock::ddi::{ChunkProtocol, DeploymentBuilder, Server, ServerBuilder, Target};
use httpmock::Method::PUT;
use serde_json::json;
use tokio::time::{sleep, timeout};

fn add_target(server: &Server, name: &str) -> (Client, Target) {
    let target = server.add_target(name);
    target.enable_websocket();

    let client = Client::builder(&server.base_url(), &server.tenant, &target.name)
        .authorization(target.client_auth.clone())
        .build()
        .expect("DDI creation failed");

    (client, target)
}

fn get_deployment() -> hawkbit_mock::ddi::Deployment {
    let artifacts = vec![(
        PathBuf::from("tests/data/test.txt"),
        "5eb63bbbe01eeed093cb22bb8f5acdc3",
        "2aae6c35c94fcfb415dbe95f408b9ce91ee846ed",
        "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9",
    )];

    DeploymentBuilder::new("10", Type::Forced, Type::Attempt)
        .chunk(ChunkProtocol::BOTH, "app", "1.0", "some-chunk", artifacts)
        .build()
}

#[tokio::test]
async fn upload_polling() {
    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.push_deployment(get_deployment());

    let update = client
        .poll()
        .await
        .expect("poll failed")
        .update()
        .expect("missing update")
        .fetch()
        .await
        .expect("failed to fetch update info");

    let mock = target.expect_feedback_upload("10", "update.log", "text/plain", b"installer log");
    update
        .upload_file("update.log", "text/plain", "installer log")
        .await
        .expect("upload failed");
    assert_eq!(mock.calls(), 1);

    // a repeated upload replaces the earlier one
    update
        .upload_file("update.log", "text/plain", "installer log")
        .await
        .expect("upload failed");
    assert_eq!(mock.calls(), 2);
}

/// The update of a deployment pushed over the stream, the server accepts uploads of `max_size` per message.
async fn stream_update(target: &Target, client: &Client, max_size: Option<u64>) -> Update {
    if let Some(max_size) = max_size {
        target.ws_enable_upload(max_size);
    }
    target.ws_push_deployment(get_deployment());

    let event = timeout(Duration::from_secs(5), client.wait_for_update())
        .await
        .expect("timeout waiting for an event")
        .expect("wait_for_update failed");
    let ServerEvent::Update(update) = event else {
        panic!("expected an update");
    };
    update.fetch().await.expect("failed to fetch update info")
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
async fn upload_stream() {
    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    let update = stream_update(&target, &client, Some(1024)).await;

    update
        .upload_file("result.json", "application/json", b"{}".to_vec())
        .await
        .expect("upload failed");

    wait_for(|| target.ws_uploaded_file("10", "result.json").is_some()).await;
    assert_eq!(
        target.ws_uploaded_file("10", "result.json"),
        Some(b"{}".to_vec())
    );

    // the file went over the stream, with the action in the envelope and without offset
    assert!(!target.ws_is_cbor());
    let received = target.ws_received();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0]["type"], "feedbackUpload");
    assert_eq!(received[0]["action"], "10");
    assert_eq!(
        received[0]["body"],
        json!({"fileName": "result.json", "contentType": "application/json", "data": "e30="})
    );

    // a repeated upload replaces the file
    update
        .upload_file("result.json", "application/json", "[]")
        .await
        .expect("upload failed");
    wait_for(|| target.ws_uploaded_file("10", "result.json") == Some(b"[]".to_vec())).await;
}

#[cfg(feature = "cbor")]
#[tokio::test]
async fn upload_stream_cbor() {
    let server = ServerBuilder::default().build();
    let target = server.add_target("Target1");
    target.enable_websocket();
    let client = Client::builder(&server.base_url(), &server.tenant, &target.name)
        .authorization(target.client_auth.clone())
        .content_type(ContentType::Cbor)
        .build()
        .expect("DDI creation failed");
    let update = stream_update(&target, &client, Some(4)).await;
    assert!(target.ws_is_cbor());

    // not valid UTF-8, sent as byte string in two messages
    let content = vec![0xff, 0, 1, 2, 3, 4, 5, 0x80];
    update
        .upload_file("fw.bin", "application/octet-stream", content.clone())
        .await
        .expect("upload failed");

    wait_for(|| target.ws_uploaded_file("10", "fw.bin") == Some(content.clone())).await;
    assert_eq!(target.ws_received().len(), 2);
}

#[tokio::test]
async fn upload_stream_in_parts() {
    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    let update = stream_update(&target, &client, Some(10)).await;

    let content: Vec<u8> = (0..25u8).collect();
    update
        .upload_file("update.log", "text/plain", content.clone())
        .await
        .expect("upload failed");

    wait_for(|| target.ws_received().len() == 3).await;
    let offsets: Vec<_> = target
        .ws_received()
        .iter()
        .map(|m| m["body"]["offset"].as_u64())
        .collect();
    assert_eq!(offsets, vec![None, Some(10), Some(20)]);
    assert_eq!(target.ws_uploaded_file("10", "update.log"), Some(content));

    // replacing a file with a shorter one starts over at offset 0
    update
        .upload_file("update.log", "text/plain", "short")
        .await
        .expect("upload failed");
    wait_for(|| target.ws_uploaded_file("10", "update.log") == Some(b"short".to_vec())).await;
}

#[tokio::test]
async fn upload_stream_not_supported() {
    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    let update = stream_update(&target, &client, None).await;

    assert!(matches!(
        update
            .upload_file("result.json", "application/json", "{}")
            .await,
        Err(Error::Websocket(WebsocketError::UploadNotSupported))
    ));
    assert!(target.ws_received().is_empty());
}

#[tokio::test]
async fn upload_invalid_file_name() {
    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.push_deployment(get_deployment());

    let update = client
        .poll()
        .await
        .expect("poll failed")
        .update()
        .expect("missing update")
        .fetch()
        .await
        .expect("failed to fetch update info");

    for name in ["", "../etc/passwd", "a/b", "a\\b", "a\nb"] {
        assert!(matches!(
            update.upload_file(name, "text/plain", "x").await,
            Err(Error::InvalidFileName)
        ));
    }
}

#[tokio::test]
async fn upload_server_error() {
    let server = httpmock::MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(PUT)
            .path("/DEFAULT/controller/v1/Target1/deploymentBase/10/feedback/update.log");
        then.status(413);
    });
    server.mock(|when, then| {
        when.method(httpmock::Method::GET)
            .path("/DEFAULT/controller/v1/Target1/deploymentBase/10");
        then.status(200).json_body(serde_json::json!({
            "id": "10",
            "deployment": { "download": "forced", "update": "forced", "chunks": [] }
        }));
    });
    server.mock(|when, then| {
        when.method(httpmock::Method::GET)
            .path("/DEFAULT/controller/v1/Target1");
        then.status(200).json_body(serde_json::json!({
            "config": { "polling": { "sleep": "00:01:00" } },
            "_links": { "deploymentBase": { "href": server.url("/DEFAULT/controller/v1/Target1/deploymentBase/10?c=1") } }
        }));
    });

    let client = Client::builder(&server.base_url(), "DEFAULT", "Target1")
        .build()
        .expect("DDI creation failed");
    let update = client
        .poll()
        .await
        .expect("poll failed")
        .update()
        .expect("missing update")
        .fetch()
        .await
        .expect("failed to fetch update info");

    let Err(Error::Server(e)) = update.upload_file("update.log", "text/plain", "x").await else {
        panic!("expected a server error");
    };
    assert_eq!(e.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(mock.calls(), 1);
}
