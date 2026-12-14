// Copyright 2020, Collabora Ltd.
// SPDX-License-Identifier: MIT OR Apache-2.0

use std::collections::HashMap;
use std::fs::File;
use std::io::prelude::*;
use std::{path::PathBuf, time::Duration};

use bytes::Bytes;
use futures::prelude::*;
use hawkbit::ddi::{
    Client, ConfirmationResponse, ContentType, Error, Execution, Finished, MaintenanceWindow, Mode,
    Progress, Type,
};
use httpmock::Method::GET;
use httpmock::{Then, When};
use serde_json::json;
use tempdir::TempDir;

use hawkbit_mock::ddi::{
    ChunkProtocol, Deployment, DeploymentBuilder, Server, ServerBuilder, Target,
};

fn init() {
    let _ = env_logger::builder().is_test(true).try_init();
}

fn add_target(server: &Server, name: &str) -> (Client, Target) {
    let target = server.add_target(name);

    let client = Client::builder(&server.base_url(), &server.tenant, &target.name)
        .authorization(target.client_auth.clone())
        .build()
        .expect("DDI creation failed");

    (client, target)
}

#[tokio::test]
async fn client_builder() {
    init();

    let server = httpmock::MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(GET)
            .path("/DEFAULT/controller/v1/Target1")
            .header("Authorization", "TargetToken secret")
            .header("User-Agent", "hawkbit-test");
        then.status(200)
            .json_body(json!({"config": {"polling": {"sleep": "00:01:00"}}}));
    });

    // settings of a pre-configured reqwest builder are kept
    let client = Client::builder(&server.base_url(), "DEFAULT", "Target1")
        .authorization(hawkbit::ddi::ClientAuthorization::TargetToken(
            "secret".to_string(),
        ))
        .reqwest_builder(reqwest::Client::builder().user_agent("hawkbit-test"))
        .timeout(Duration::from_secs(5))
        .content_type(ContentType::Json)
        .build()
        .expect("DDI creation failed");
    client.poll().await.expect("poll failed");
    assert_eq!(mock.calls(), 1);

    // by default, no authorization is sent
    let mock = server.mock(|when, then| {
        when.method(GET)
            .path("/DEFAULT/controller/v1/Target2")
            .header_missing("Authorization");
        then.status(200).json_body(json!({}));
    });
    Client::builder(&server.base_url(), "DEFAULT", "Target2")
        .build()
        .expect("DDI creation failed")
        .poll()
        .await
        .expect("poll failed");
    assert_eq!(mock.calls(), 1);

    assert!(matches!(
        Client::builder("not a url", "DEFAULT", "Target1").build(),
        Err(Error::ParseUrlError(_))
    ));
    assert!(matches!(
        Client::builder(&server.base_url(), "DEFAULT", "Target1")
            .server_cert("does/not/exist.pem")
            .build(),
        Err(Error::Io(_))
    ));
    assert!(matches!(
        Client::builder(&server.base_url(), "DEFAULT", "Target1")
            .client_cert("does/not/exist.pem")
            .build(),
        Err(Error::Io(_))
    ));
}

#[tokio::test]
async fn poll() {
    init();

    let server = ServerBuilder::default().tenant("my-tenant").build();
    let (client, target) = add_target(&server, "Target1");

    assert_eq!(target.poll_hits(), 0);

    // Try polling twice
    for i in 0..2 {
        let reply = client.poll().await.expect("poll failed");
        assert_eq!(
            reply.polling_sleep().unwrap(),
            Some(Duration::from_secs(60))
        );
        assert!(reply.config_data_request().is_none());
        assert!(reply.update().is_none());
        assert_eq!(target.poll_hits(), i + 1);
    }
}

#[tokio::test]
async fn upload_config() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");

    let expected_config_data = json!({
        "mode" : "merge",
        "data" : {
            "awesome" : "true",
        }
    });
    target.request_config(expected_config_data);

    let reply = client.poll().await.expect("poll failed");
    let config_data_req = reply
        .config_data_request()
        .expect("missing config data request");
    assert!(reply.update().is_none());

    // data must not be empty
    assert!(matches!(
        config_data_req
            .upload(Some(Mode::Merge), HashMap::new())
            .await,
        Err(Error::EmptyConfigData)
    ));
    assert_eq!(target.config_data_hits(), 0);

    let config = HashMap::from([("awesome".to_string(), "true".to_string())]);

    config_data_req
        .upload(Some(Mode::Merge), config)
        .await
        .expect("upload config failed");

    assert_eq!(target.poll_hits(), 1);
    assert_eq!(target.config_data_hits(), 1);
}

fn artifact_path() -> PathBuf {
    let mut test_artifact = PathBuf::new();
    test_artifact.push("tests");
    test_artifact.push("data");
    test_artifact.push("test.txt");

    test_artifact
}

fn get_deployment(needs_confirmation: bool, valid_checksums: bool) -> Deployment {
    let test_artifact = artifact_path();

    let artifacts = if valid_checksums {
        vec![(
            test_artifact,
            "5eb63bbbe01eeed093cb22bb8f5acdc3",
            "2aae6c35c94fcfb415dbe95f408b9ce91ee846ed",
            "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9",
        )]
    } else {
        vec![(test_artifact, "badger", "badger", "badger")]
    };

    DeploymentBuilder::new("10", Type::Forced, Type::Attempt)
        .confirmation_required(needs_confirmation)
        .maintenance_window(MaintenanceWindow::Available)
        .chunk(
            ChunkProtocol::BOTH,
            "app-both",
            "1.0",
            "some-chunk",
            artifacts.clone(),
        )
        .chunk_with_metadata(
            ChunkProtocol::HTTP,
            "app-http",
            "1.0",
            "some-chunk",
            artifacts.clone(),
            vec![("key1".to_string(), "value1".to_string())],
        )
        .chunk_with_metadata(
            ChunkProtocol::HTTPS,
            "app-https",
            "1.0",
            "some-chunk",
            artifacts,
            vec![
                ("key2".to_string(), "value2".to_string()),
                ("key3".to_string(), "value3".to_string()),
            ],
        )
        .build()
}

#[tokio::test]
async fn deployment() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.push_deployment(get_deployment(false, true));

    let reply = client.poll().await.expect("poll failed");
    assert!(reply.config_data_request().is_none());
    assert_eq!(target.deployment_hits(), 0);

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
    assert_eq!(update.chunks().count(), 3);

    let mut chunks = update.chunks();
    for p in &[
        ChunkProtocol::BOTH,
        ChunkProtocol::HTTP,
        ChunkProtocol::HTTPS,
    ] {
        // Check chunk
        let chunk = chunks.next().unwrap();
        let name = match p {
            ChunkProtocol::BOTH => "app-both",
            ChunkProtocol::HTTP => "app-http",
            ChunkProtocol::HTTPS => "app-https",
        };
        assert_eq!(chunk.part(), name);
        assert_eq!(chunk.version(), "1.0");
        assert_eq!(chunk.name(), "some-chunk");
        assert_eq!(chunk.artifacts().count(), 1);

        let art = chunk.artifacts().next().unwrap();
        assert_eq!(art.filename(), "test.txt");
        assert_eq!(art.size(), Some(11));

        let out_dir = TempDir::new("test-hawkbitrs").expect("Failed to create temp dir");
        let artifacts = chunk
            .download(out_dir.path())
            .await
            .expect("Failed to download update");

        // Check artifact
        assert_eq!(artifacts.len(), 1);
        let p = artifacts[0].file();
        assert_eq!(p.file_name().unwrap(), "test.txt");
        assert!(p.exists());

        #[cfg(feature = "hash-md5")]
        assert_eq!(
            artifacts[0].md5().as_deref(),
            Some("5eb63bbbe01eeed093cb22bb8f5acdc3")
        );
        #[cfg(feature = "hash-sha1")]
        assert_eq!(
            artifacts[0].sha1().as_deref(),
            Some("2aae6c35c94fcfb415dbe95f408b9ce91ee846ed")
        );
        #[cfg(feature = "hash-sha256")]
        assert_eq!(
            artifacts[0].sha256().as_deref(),
            Some("b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9")
        );

        #[cfg(feature = "hash-md5")]
        artifacts[0].check_md5().await.expect("invalid md5");
        #[cfg(feature = "hash-sha1")]
        artifacts[0].check_sha1().await.expect("invalid sha1");
        #[cfg(feature = "hash-sha256")]
        artifacts[0].check_sha256().await.expect("invalid sha256");
    }
}

#[tokio::test]
async fn resume_download() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");

    let test_artifact = artifact_path();

    let artifacts = vec![(
        test_artifact,
        "5eb63bbbe01eeed093cb22bb8f5acdc3",
        "2aae6c35c94fcfb415dbe95f408b9ce91ee846ed",
        "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9",
    )];

    let deployment = DeploymentBuilder::new("10", Type::Forced, Type::Attempt)
        .confirmation_required(false)
        .maintenance_window(MaintenanceWindow::Available)
        .chunk_with_mock(
            ChunkProtocol::BOTH,
            "app-both",
            "1.0",
            "some-chunk",
            artifacts.clone(),
            // Modify the artifact to be a partial download
            Box::new(|when: When, then: Then| {
                let when = when.method(GET).path("/download/test.txt");

                when.header("Range", "bytes=5-");

                then.status(206).body(" world");
            }),
        )
        .build();

    target.push_deployment(deployment);

    let reply = client.poll().await.expect("poll failed");
    assert!(reply.config_data_request().is_none());
    assert_eq!(target.deployment_hits(), 0);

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

    let mut chunks = update.chunks();
    let chunk = chunks.next().unwrap();
    assert_eq!(chunk.name(), "some-chunk");
    assert_eq!(chunk.artifacts().count(), 1);

    let art = chunk.artifacts().next().unwrap();
    assert_eq!(art.filename(), "test.txt");
    assert_eq!(art.size(), Some(11));

    let out_dir = TempDir::new("test-hawkbitrs").expect("Failed to create temp dir");
    let mut partial_download_file = out_dir.path().to_path_buf();
    partial_download_file.push("some-chunk");
    partial_download_file.push("test.txt.part");
    // Write a wrong prefix to the part file to be able to test whether
    // the download is resumed or simply overwritten.
    tokio::fs::create_dir_all(partial_download_file.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(partial_download_file, b"HELLO")
        .await
        .unwrap();
    let artifacts = chunk
        .download(out_dir.path())
        .await
        .expect("Failed to download update");

    // Check artifact
    assert_eq!(artifacts.len(), 1);
    let p = artifacts[0].file();
    assert_eq!(p.file_name().unwrap(), "test.txt");
    assert!(p.exists());
    assert_eq!(tokio::fs::read_to_string(p).await.unwrap(), "HELLO world");
}

#[tokio::test]
async fn send_deployment_feedback() {
    init();

    let server = ServerBuilder::default().build();
    let deploy = get_deployment(false, true);
    let deploy_id = deploy.id.clone();
    let (client, target) = add_target(&server, "Target1");
    target.push_deployment(deploy);

    let reply = client.poll().await.expect("poll failed");
    let update = reply.update().expect("missing update");
    let update = update.fetch().await.expect("failed to fetch update info");

    // Send feedback without progress
    let mut mock = target.expect_deployment_feedback(
        &deploy_id,
        Execution::Proceeding,
        Finished::None,
        None,
        None,
        vec!["Downloading"],
    );
    assert_eq!(mock.calls(), 0);

    update
        .send_feedback(
            Execution::Proceeding,
            Finished::None,
            None,
            vec!["Downloading"],
        )
        .await
        .expect("Failed to send feedback");
    assert_eq!(mock.calls(), 1);
    mock.delete();

    // Send feedback with progress and code
    let mut mock = target.expect_deployment_feedback(
        &deploy_id,
        Execution::Closed,
        Finished::Success,
        Some(json!({"cnt": 2, "of": 5})),
        Some(200),
        vec!["Done"],
    );
    assert_eq!(mock.calls(), 0);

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
    let deploy = get_deployment(true, true);
    let deploy_id = deploy.id.clone();
    let (client, target) = add_target(&server, "Target1");
    target.push_deployment(deploy);

    let reply = client.poll().await.expect("poll failed");
    let confirmation = reply
        .confirmation_base()
        .expect("missing confirmation request");

    // Decline the confirmation
    let mut mock =
        target.expect_confirmation_feedback(&deploy_id, None, ConfirmationResponse::Denied, vec![]);
    assert_eq!(mock.calls(), 0);

    confirmation
        .decline(None, vec![])
        .await
        .expect("Failed to send feedback");
    assert_eq!(mock.calls(), 1);
    mock.delete();

    let reply = client.poll().await.expect("poll failed");
    let confirmation = reply
        .confirmation_base()
        .expect("missing confirmation request");
    let update_info = confirmation
        .update_info()
        .await
        .expect("failed to fetch update info");

    let action_id = update_info.action_id();
    assert_eq!(action_id, deploy_id);

    assert_eq!(
        update_info.metadata(),
        confirmation.metadata().await.unwrap()
    );

    // Accept the confirmation
    let mut mock = target.expect_confirmation_feedback(
        &deploy_id,
        Some(200),
        ConfirmationResponse::Confirmed,
        vec!["Update accepted"],
    );
    assert_eq!(mock.calls(), 0);

    confirmation
        .confirm(Some(200), vec!["Update accepted"])
        .await
        .expect("Failed to send feedback");
    assert_eq!(mock.calls(), 1);
    mock.delete();
}

#[tokio::test]
async fn confirmation_metadata() {
    init();

    let server = ServerBuilder::default().build();
    let deploy = get_deployment(true, true);
    let (client, target) = add_target(&server, "Target1");
    target.push_deployment(deploy);

    let reply = client.poll().await.expect("poll failed");
    let confirmation = reply
        .confirmation_base()
        .expect("missing confirmation request");

    let metadata = confirmation
        .metadata()
        .await
        .expect("failed to fetch metadata");
    assert_eq!(metadata.len(), 3);
    assert_eq!(metadata[0], ("key1".to_string(), "value1".to_string()));
    assert_eq!(metadata[1], ("key2".to_string(), "value2".to_string()));
    assert_eq!(metadata[2], ("key3".to_string(), "value3".to_string()));
}

#[tokio::test]
async fn config_then_deploy() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");

    let reply = client.poll().await.expect("poll failed");
    assert!(reply.config_data_request().is_none());
    assert!(reply.update().is_none());

    // server requests config
    let expected_config_data = json!({
        "mode" : "merge",
        "data" : {
            "awesome" : "true",
        }
    });
    target.request_config(expected_config_data);

    let reply = client.poll().await.expect("poll failed");
    assert!(reply.config_data_request().is_some());
    assert!(reply.update().is_none());

    // server pushes an update
    target.push_deployment(get_deployment(false, true));

    let reply = client.poll().await.expect("poll failed");
    assert!(reply.config_data_request().is_some());
    assert!(reply.update().is_some());
}

#[tokio::test]
async fn download_stream() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");

    target.push_deployment(get_deployment(false, true));
    let reply = client.poll().await.expect("poll failed");

    let update = reply.update().expect("missing update");
    let update = update.fetch().await.expect("failed to fetch update info");
    let chunk = update.chunks().next().unwrap();
    let art = chunk.artifacts().next().unwrap();

    async fn check_download(mut stream: Box<dyn Stream<Item = Result<Bytes, Error>> + Unpin>) {
        let mut downloaded: Vec<u8> = Vec::new();
        while let Some(b) = stream.next().await {
            downloaded.extend(b.unwrap().as_ref());
        }

        // Compare downloaded content with the actual file
        let mut art_file = File::open(&artifact_path()).expect("failed to open artifact");
        let mut expected = Vec::new();
        art_file
            .read_to_end(&mut expected)
            .expect("failed to read artifact");

        assert_eq!(downloaded, expected);
    }

    // Download artifact using the stream API
    let stream = art
        .download_stream()
        .await
        .expect("failed to get download stream");
    check_download(Box::new(stream)).await;

    cfg_if::cfg_if! {
        if #[cfg(feature = "hash-md5")] {
            let stream = art
                .download_stream_with_md5_check()
                .await
                .expect("failed to get download stream");
            check_download(Box::new(stream)).await;
        }
    }

    cfg_if::cfg_if! {
        if #[cfg(feature = "hash-sha1")] {
            let stream = art
                .download_stream_with_sha1_check()
                .await
                .expect("failed to get download stream");
            check_download(Box::new(stream)).await;
        }
    }

    cfg_if::cfg_if! {
        if #[cfg(feature = "hash-sha256")] {
            let stream = art
                .download_stream_with_sha256_check()
                .await
                .expect("failed to get download stream");
            check_download(Box::new(stream)).await;
        }
    }
}

#[cfg(feature = "hash-digest")]
#[tokio::test]
async fn wrong_checksums() {
    use assert_matches::assert_matches;
    use hawkbit::ddi::ChecksumType;

    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");

    target.push_deployment(get_deployment(false, false));
    let reply = client.poll().await.expect("poll failed");

    let update = reply.update().expect("missing update");
    let update = update.fetch().await.expect("failed to fetch update info");
    let chunk = update.chunks().next().unwrap();
    let art = chunk.artifacts().next().unwrap();

    let out_dir = TempDir::new("test-hawkbitrs").expect("Failed to create temp dir");
    let downloaded = art
        .download(out_dir.path())
        .await
        .expect("failed to download artifact");

    #[cfg(feature = "hash-md5")]
    assert_matches!(
        downloaded.check_md5().await,
        Err(Error::ChecksumError(ChecksumType::Md5))
    );

    #[cfg(feature = "hash-md5")]
    assert_eq!(downloaded.md5().as_deref(), Some("badger"));

    #[cfg(feature = "hash-sha1")]
    assert_matches!(
        downloaded.check_sha1().await,
        Err(Error::ChecksumError(ChecksumType::Sha1))
    );

    #[cfg(feature = "hash-sha1")]
    assert_eq!(downloaded.sha1().as_deref(), Some("badger"));

    #[cfg(feature = "hash-sha256")]
    assert_matches!(
        downloaded.check_sha256().await,
        Err(Error::ChecksumError(ChecksumType::Sha256))
    );

    #[cfg(feature = "hash-sha256")]
    assert_eq!(downloaded.sha256().as_deref(), Some("badger"));

    cfg_if::cfg_if! {
        if #[cfg(feature = "hash-md5")] {
            let stream = art
                .download_stream_with_md5_check()
                .await
                .expect("failed to get download stream");
            let end = stream.skip_while(|b| future::ready(b.is_ok())).next().await;
            assert_matches!(end, Some(Err(Error::ChecksumError(ChecksumType::Md5))));
        }
    }

    cfg_if::cfg_if! {
        if #[cfg(feature = "hash-sha1")] {
            let stream = art
                .download_stream_with_sha1_check()
                .await
                .expect("failed to get download stream");
            let end = stream.skip_while(|b| future::ready(b.is_ok())).next().await;
            assert_matches!(end, Some(Err(Error::ChecksumError(ChecksumType::Sha1))));
        }
    }

    cfg_if::cfg_if! {
        if #[cfg(feature = "hash-sha256")] {
            let stream = art
                .download_stream_with_sha256_check()
                .await
                .expect("failed to get download stream");
            let end = stream.skip_while(|b| future::ready(b.is_ok())).next().await;
            assert_matches!(end, Some(Err(Error::ChecksumError(ChecksumType::Sha256))));
        }
    }
}

#[tokio::test]
async fn cancel_action() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.cancel_action("10");

    let reply = client.poll().await.expect("poll failed");
    assert!(reply.config_data_request().is_none());
    assert!(reply.update().is_none());
    let cancel_action = reply.cancel_action().expect("missing cancel action");

    let info = cancel_action
        .fetch()
        .await
        .expect("failed to fetch cancel action");
    let id = info.stop_id().to_string();
    assert_eq!(id, "10");
    assert_eq!(info.action_id(), Some("10"));

    assert_eq!(target.poll_hits(), 1);
    assert_eq!(target.cancel_action_hits(), 1);

    let mut mock = target.expect_cancel_feedback(
        &id,
        Execution::Proceeding,
        Finished::None,
        Some(200),
        vec!["Cancelling"],
    );
    assert_eq!(mock.calls(), 0);

    cancel_action
        .send_feedback(
            Execution::Proceeding,
            Finished::None,
            Some(200),
            vec!["Cancelling"],
        )
        .await
        .expect("Failed to send feedback");
    assert_eq!(mock.calls(), 1);
    mock.delete();
}

#[tokio::test]
async fn cancel_action_results() {
    init();

    let server = ServerBuilder::default().build();
    let (client, target) = add_target(&server, "Target1");
    target.cancel_action("10");

    let reply = client.poll().await.expect("poll failed");
    let cancel_action = reply.cancel_action().expect("missing cancel action");

    let mut mock =
        target.expect_cancel_feedback("10", Execution::Closed, Finished::Success, None, vec![]);
    cancel_action
        .send_cancel_success(None, vec![])
        .await
        .expect("Failed to send feedback");
    assert_eq!(mock.calls(), 1);
    mock.delete();

    let mut mock = target.expect_cancel_feedback(
        "10",
        Execution::Closed,
        Finished::Failure,
        Some(500),
        vec!["Failed"],
    );
    cancel_action
        .send_cancel_failure(Some(500), vec!["Failed"])
        .await
        .expect("Failed to send feedback");
    assert_eq!(mock.calls(), 1);
    mock.delete();

    let mut mock = target.expect_cancel_feedback(
        "10",
        Execution::Rejected,
        Finished::None,
        None,
        vec!["Already started"],
    );
    cancel_action
        .send_cancel_rejected(None, vec!["Already started"])
        .await
        .expect("Failed to send feedback");
    assert_eq!(mock.calls(), 1);
    mock.delete();
}

#[tokio::test]
async fn client_authorization() {
    init();

    let server = ServerBuilder::default()
        .target_authorization(hawkbit_mock::ddi::TargetAuthorization::None)
        .build();
    let (client, _target) = add_target(&server, "Target1");

    client.poll().await.expect("poll failed");

    let server = ServerBuilder::default()
        .target_authorization(hawkbit_mock::ddi::TargetAuthorization::TargetToken)
        .build();
    let _ = add_target(&server, "Target2");
    // create the client manually to control the authorization method
    let client1 = Client::builder(&server.base_url(), &server.tenant, "Target2")
        .authorization(hawkbit::ddi::ClientAuthorization::TargetToken(
            "KeyTarget2".to_string(),
        ))
        .build()
        .unwrap();
    let client2 = Client::builder(&server.base_url(), &server.tenant, "Target2")
        .authorization(hawkbit::ddi::ClientAuthorization::TargetToken(
            "WrongToken".to_string(),
        ))
        .build()
        .unwrap();
    let client3 = Client::builder(&server.base_url(), &server.tenant, "Target2")
        .authorization(hawkbit::ddi::ClientAuthorization::None)
        .build()
        .unwrap();

    client1.poll().await.expect("poll failed");
    client2
        .poll()
        .await
        .expect_err("poll with wrong token succeeded");
    client3
        .poll()
        .await
        .expect_err("poll without token succeeded");

    let server = ServerBuilder::default()
        .target_authorization(hawkbit_mock::ddi::TargetAuthorization::GatewayToken)
        .build();
    let _ = add_target(&server, "Target3");
    // create the client manually to control the authorization method
    let client1 = Client::builder(&server.base_url(), &server.tenant, "Target3")
        .authorization(hawkbit::ddi::ClientAuthorization::GatewayToken(
            "KeyDEFAULT".to_string(),
        ))
        .build()
        .unwrap();
    let client2 = Client::builder(&server.base_url(), &server.tenant, "Target3")
        .authorization(hawkbit::ddi::ClientAuthorization::GatewayToken(
            "WrongToken".to_string(),
        ))
        .build()
        .unwrap();
    let client3 = Client::builder(&server.base_url(), &server.tenant, "Target3")
        .authorization(hawkbit::ddi::ClientAuthorization::TargetToken(
            "KeyTarget3".to_string(),
        ))
        .build()
        .unwrap();

    client1.poll().await.expect("poll failed");
    client2
        .poll()
        .await
        .expect_err("poll with wrong token succeeded");
    client3
        .poll()
        .await
        .expect_err("poll with TargetToken succeeded");
}

#[tokio::test]
async fn certificate() {
    init();

    // the mock server used by hawkbit_mock does not support https, so we
    // cannot test it fully, but we can at least test loading a certificate
    // file.
    let server = ServerBuilder::default()
        .target_authorization(hawkbit_mock::ddi::TargetAuthorization::None)
        .build();
    let (_client, _target) = add_target(&server, "Target1");
    let client1 = Client::builder(&server.base_url(), &server.tenant, "Target1")
        .authorization(hawkbit::ddi::ClientAuthorization::TargetToken(
            "KeyTarget1".to_string(),
        ))
        .server_cert("tests/data/test.txt")
        .build()
        .unwrap();

    // this returns an error, as the mock server does not use https
    client1.poll().await.unwrap_err();
}

fn raw_client(server: &httpmock::MockServer) -> Client {
    Client::builder(&server.base_url(), "DEFAULT", "Target1")
        .build()
        .expect("DDI creation failed")
}

fn server_error(err: Error) -> hawkbit::ddi::ServerError {
    match err {
        Error::Server(e) => *e,
        other => panic!("expected a server error, got {:?}", other),
    }
}

#[tokio::test]
async fn server_error_details() {
    init();

    let server = httpmock::MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(GET).path("/DEFAULT/controller/v1/Target1");
        then.status(404)
            .header("Content-Type", "application/json")
            .json_body(json!({
                "exceptionClass": "org.eclipse.hawkbit.repository.exception.EntityNotFoundException",
                "errorCode": "hawkbit.server.error.repo.entitiyNotFound",
                "message": "Target with given ID Target1 not found.",
                "info": {"type": "Target"}
            }));
    });

    let err = raw_client(&server)
        .poll()
        .await
        .expect_err("poll should fail");
    assert_eq!(mock.calls(), 1);

    let message = err.to_string();
    assert!(message.contains("404"), "{}", message);
    assert!(
        message.contains("Target with given ID Target1 not found."),
        "{}",
        message
    );
    assert!(
        message.contains("hawkbit.server.error.repo.entitiyNotFound"),
        "{}",
        message
    );

    let e = server_error(err);
    assert_eq!(e.status().as_u16(), 404);
    assert_eq!(e.retry_after(), None);
    let info = e.info().expect("missing error details");
    assert_eq!(
        info.exception_class(),
        Some("org.eclipse.hawkbit.repository.exception.EntityNotFoundException")
    );
    assert_eq!(
        info.error_code(),
        Some("hawkbit.server.error.repo.entitiyNotFound")
    );
    assert_eq!(
        info.message(),
        Some("Target with given ID Target1 not found.")
    );
    assert_eq!(info.info().unwrap()["type"], "Target");
}

#[tokio::test]
async fn server_error_without_details() {
    init();

    let server = httpmock::MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/DEFAULT/controller/v1/Target1");
        then.status(500).body("boom");
    });

    let err = raw_client(&server)
        .poll()
        .await
        .expect_err("poll should fail");
    assert_eq!(
        err.to_string(),
        "Server replied with 500 Internal Server Error: boom"
    );

    let e = server_error(err);
    assert_eq!(e.status().as_u16(), 500);
    assert!(e.info().is_none());
    assert_eq!(e.body(), "boom");
}

#[tokio::test]
async fn too_many_requests() {
    init();

    let server = httpmock::MockServer::start();
    server.mock(|when, then| {
        when.method(GET).path("/DEFAULT/controller/v1/Target1");
        then.status(429).header("Retry-After", "2");
    });

    let e = server_error(
        raw_client(&server)
            .poll()
            .await
            .expect_err("poll should fail"),
    );
    assert_eq!(e.status().as_u16(), 429);
    assert_eq!(e.retry_after(), Some(Duration::from_secs(2)));
}

#[tokio::test]
async fn resume_not_satisfiable() {
    init();

    let server = httpmock::MockServer::start();
    let controller = "/DEFAULT/controller/v1/Target1";
    let deployment_url = server.url(format!("{}/deploymentBase/10", controller));
    server.mock(|when, then| {
        when.method(GET).path(controller);
        then.status(200).json_body(json!({
            "config": {"polling": {"sleep": "00:01:00"}},
            "_links": {"deploymentBase": {"href": deployment_url}}
        }));
    });
    let download_url = server.url("/download/test.txt");
    server.mock(|when, then| {
        when.method(GET)
            .path(format!("{}/deploymentBase/10", controller));
        then.status(200).json_body(json!({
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
                        "_links": {"download": {"href": download_url}}
                    }]
                }]
            }
        }));
    });
    // The part file is larger than the artifact
    let mut range = server.mock(|when, then| {
        when.method(GET)
            .path("/download/test.txt")
            .header("Range", "bytes=5-");
        then.status(416);
    });
    let mut full = server.mock(|when, then| {
        when.method(GET)
            .path("/download/test.txt")
            .header_missing("Range");
        then.status(200).body("hello world");
    });

    let client = raw_client(&server);
    let reply = client.poll().await.expect("poll failed");
    let update = reply.update().expect("missing update");
    let update = update.fetch().await.expect("failed to fetch update info");

    let out_dir = TempDir::new("test-hawkbitrs").expect("Failed to create temp dir");
    let mut part = out_dir.path().to_path_buf();
    part.push("chunk");
    part.push("test.txt.part");
    tokio::fs::create_dir_all(part.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&part, b"HELLO").await.unwrap();

    let artifacts = update
        .download(out_dir.path())
        .await
        .expect("Failed to download update");
    assert_eq!(range.calls(), 1);
    assert_eq!(full.calls(), 1);
    assert_eq!(artifacts.len(), 1);
    assert_eq!(
        tokio::fs::read_to_string(artifacts[0].file())
            .await
            .unwrap(),
        "hello world"
    );
    range.delete();
    full.delete();
}
