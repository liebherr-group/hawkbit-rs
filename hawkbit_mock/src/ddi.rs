// Copyright 2020, Collabora Ltd.
// SPDX-License-Identifier: MIT OR Apache-2.0

//! [Direct Device Integration](https://www.eclipse.org/hawkbit/apis/ddi_api/) mock server.
//!
//! This module provides a hawkBit mock server implementing the [DDI API](https://www.eclipse.org/hawkbit/apis/ddi_api/).
//! It can be instrumented to test any hawkbit client.
//!
//! # Examples
//!
//! ```
//! use hawkbit_mock::ddi::ServerBuilder;
//!
//! let server = ServerBuilder::default().build();
//! let target = server.add_target("Target1");
//! ```
//!
//! You can tell call [`Target::request_config`] or [`Target::push_deployment`] to
//! to interact with the server.
//!
//! Check the the hawbit crate for actual tests using this mock server.
//!
//! Like the real server, the mock negotiates the encoding of each request: replies are encoded
//! as CBOR if the client asks for it with an `Accept: application/cbor` header and as JSON
//! otherwise, and request bodies are decoded according to their `Content-Type` (JSON or CBOR).

// FIXME: set link to hawbit/tests/tests.rs once we have the final public repo

use std::rc::Rc;
use std::{
    cell::{Cell, RefCell},
    path::PathBuf,
};

use httpmock::HttpMockRequest;
use httpmock::HttpMockResponse;
use httpmock::{
    Method::{GET, POST, PUT},
    Mock, MockExt, MockServer,
};
use httpmock::{Then, When};
use serde_json::{json, Map, Value};

use hawkbit::ddi::{
    ClientAuthorization, ConfirmationResponse, Execution, Finished, MaintenanceWindow, Type,
};

/// An action feedback has a timestamp (its value depends on the time of the test) and no `id`,
/// which is not part of the DDI schema.
fn has_timestamp_and_no_id(request: &HttpMockRequest) -> bool {
    let body = request_body(request).unwrap_or(Value::Null);
    body["timestamp"].is_u64() && body.get("id").is_none()
}

fn header(request: &HttpMockRequest, name: &str) -> Option<String> {
    let value = request
        .headers()
        .get(name)?
        .to_str()
        .ok()?
        .to_ascii_lowercase();
    Some(value)
}

/// Decode the body of a request according to its `Content-Type`.
fn request_body(request: &HttpMockRequest) -> Option<Value> {
    let content_type = header(request, "content-type")?;
    if content_type.contains("cbor") {
        ciborium::from_reader(request.body_ref()).ok()
    } else if content_type.contains("json") {
        serde_json::from_slice(request.body_ref()).ok()
    } else {
        None
    }
}

/// The real server encodes the `_links` object of CBOR documents as a `links` list of links
/// having a `rel` field.
fn cbor_links(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| match (key.as_str(), value) {
                    ("_links", Value::Object(links)) => {
                        let links = links.iter().map(|(rel, link)| {
                            let mut link = cbor_links(link);
                            if let Value::Object(fields) = &mut link {
                                fields.insert("rel".to_string(), json!(rel));
                            }
                            link
                        });
                        ("links".to_string(), Value::Array(links.collect()))
                    }
                    _ => (key.clone(), cbor_links(value)),
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(cbor_links).collect()),
        other => other.clone(),
    }
}

/// Reply with `body` encoded as asked by the `Accept` header of the request.
fn negotiated(request: &HttpMockRequest, body: &Value) -> HttpMockResponse {
    let wants_cbor = header(request, "accept").is_some_and(|v| v.contains("application/cbor"));
    let (content_type, body) = if wants_cbor {
        let mut buf = Vec::new();
        if let Err(e) = ciborium::into_writer(&cbor_links(body), &mut buf) {
            return HttpMockResponse::builder()
                .status(500)
                .body(format!("failed to encode CBOR: {}", e))
                .build();
        }
        ("application/cbor", buf)
    } else {
        ("application/json", body.to_string().into_bytes())
    };

    HttpMockResponse::builder()
        .status(200)
        .header("Content-Type", content_type)
        .body(body)
        .build()
}

/// Whether `actual` contains everything of `expected`, objects may have additional fields.
fn includes(actual: &Value, expected: &Value) -> bool {
    match (actual, expected) {
        (Value::Object(actual), Value::Object(expected)) => expected
            .iter()
            .all(|(k, v)| actual.get(k).is_some_and(|a| includes(a, v))),
        (Value::Array(actual), Value::Array(expected)) => {
            actual.len() == expected.len()
                && actual.iter().zip(expected).all(|(a, e)| includes(a, e))
        }
        _ => actual == expected,
    }
}

/// Match requests whose body, JSON or CBOR, is `expected`.
fn body_equals(expected: Value) -> impl Fn(&HttpMockRequest) -> bool + Send + Sync + 'static {
    move |request| request_body(request).is_some_and(|body| body == expected)
}

/// Match requests whose body, JSON or CBOR, includes `expected`.
fn body_includes(expected: Value) -> impl Fn(&HttpMockRequest) -> bool + Send + Sync + 'static {
    move |request| request_body(request).is_some_and(|body| includes(&body, &expected))
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
/// Authorization method that is required in requests by the target
pub enum TargetAuthorization {
    /// No authorization
    None,
    /// Require a target token
    TargetToken,
    /// Require a gateway token
    GatewayToken,
}

/// Builder of [`Server`].
///
/// # Examples
///
/// ```
/// use hawkbit_mock::ddi::ServerBuilder;
///
/// let server = ServerBuilder::default().build();
/// ```
pub struct ServerBuilder {
    tenant: String,
    target_authorization: TargetAuthorization,
}

impl Default for ServerBuilder {
    fn default() -> Self {
        Self {
            tenant: "DEFAULT".into(),
            target_authorization: TargetAuthorization::TargetToken,
        }
    }
}

impl ServerBuilder {
    /// Set the tenant of the server, default to `DEFAULT`.
    pub fn tenant(self, tenant: &str) -> Self {
        let mut builder = self;
        builder.tenant = tenant.to_string();
        builder
    }

    /// Set the client authorization method, default to `TargetToken`.
    pub fn target_authorization(self, target_authorization: TargetAuthorization) -> Self {
        let mut builder = self;
        builder.target_authorization = target_authorization;
        builder
    }

    /// Create the [`Server`].
    pub fn build(self) -> Server {
        Server {
            server: Rc::new(MockServer::start()),
            tenant: self.tenant,
            target_authorization: self.target_authorization,
        }
    }
}

/// Mock DDI server instance.
pub struct Server {
    /// The tenant of the server.
    pub tenant: String,
    /// The authorization method of the server.
    pub target_authorization: TargetAuthorization,
    server: Rc<MockServer>,
}

impl Server {
    /// The base URL of the server, such as `http://my-server.com:8080`
    pub fn base_url(&self) -> String {
        self.server.base_url()
    }

    /// Add a new target named `name` to the server.
    pub fn add_target(&self, name: &str) -> Target {
        let client_auth = match self.target_authorization {
            TargetAuthorization::None => ClientAuthorization::None,
            TargetAuthorization::TargetToken => {
                ClientAuthorization::TargetToken(format!("Key{}", name))
            }
            TargetAuthorization::GatewayToken => {
                ClientAuthorization::GatewayToken(format!("Key{}", self.tenant))
            }
        };
        Target::new(name, &self.server, &self.tenant, &client_auth)
    }
}

/// A configured device the server can request configuration for and push updates to.
pub struct Target {
    /// The name of the target.
    pub name: String,
    /// The secret authentification token used to identify the target on the server.
    pub client_auth: ClientAuthorization,
    server: Rc<MockServer>,
    tenant: String,
    poll: Cell<usize>,
    config_data: RefCell<Option<PendingAction>>,
    confirmation: RefCell<Option<PendingAction>>,
    deployment: RefCell<Option<PendingAction>>,
    cancel_action: RefCell<Option<PendingAction>>,
    #[cfg(feature = "websocket")]
    ws: RefCell<Option<crate::ws::WsServer>>,
}

impl Target {
    fn new(
        name: &str,
        server: &Rc<MockServer>,
        tenant: &str,
        client_auth: &ClientAuthorization,
    ) -> Self {
        let poll = Self::create_poll(
            server,
            tenant,
            name,
            client_auth,
            None,
            None,
            None,
            None,
            None,
        );
        Target {
            name: name.to_string(),
            client_auth: client_auth.clone(),
            server: server.clone(),
            tenant: tenant.to_string(),
            poll: Cell::new(poll),
            config_data: RefCell::new(None),
            confirmation: RefCell::new(None),
            deployment: RefCell::new(None),
            cancel_action: RefCell::new(None),
            #[cfg(feature = "websocket")]
            ws: RefCell::new(None),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn create_poll(
        server: &MockServer,
        tenant: &str,
        name: &str,
        client_auth: &ClientAuthorization,
        expected_config_data: Option<&PendingAction>,
        confirmation: Option<&PendingAction>,
        deployment: Option<&PendingAction>,
        cancel_action: Option<&PendingAction>,
        stream: Option<&str>,
    ) -> usize {
        let mut links = Map::new();

        if let Some(href) = stream {
            links.insert("stream".into(), json!({ "href": href }));
        }
        if let Some(pending) = expected_config_data {
            links.insert("configData".into(), json!({ "href": pending.path }));
        }
        if let Some(pending) = confirmation {
            links.insert("confirmationBase".into(), json!({ "href": pending.path }));
        }
        if let Some(pending) = deployment {
            links.insert("deploymentBase".into(), json!({ "href": pending.path }));
        }
        if let Some(pending) = cancel_action {
            links.insert("cancelAction".into(), json!({ "href": pending.path }));
        }

        let response = json!({
            "config": {
                "polling": {
                    "sleep": "00:01:00"
                }
            },
            "_links": links
        });

        let mock = server.mock(|when, then| {
            let when = when
                .method(GET)
                .path(format!("/{}/controller/v1/{}", tenant, name));

            match client_auth {
                ClientAuthorization::None => { /* do not require Authorization header */ }
                ClientAuthorization::TargetToken(key) => {
                    when.header("Authorization", format!("TargetToken {}", key));
                }
                ClientAuthorization::GatewayToken(key) => {
                    when.header("Authorization", format!("GatewayToken {}", key));
                }
            };

            then.respond_with(move |request| negotiated(request, &response));
        });

        mock.id()
    }

    fn update_poll(&self) {
        let old = self.poll.replace(Self::create_poll(
            &self.server,
            &self.tenant,
            &self.name,
            &self.client_auth,
            self.config_data.borrow().as_ref(),
            self.confirmation.borrow().as_ref(),
            self.deployment.borrow().as_ref(),
            self.cancel_action.borrow().as_ref(),
            self.stream_url().as_deref(),
        ));

        let mut old = Mock::new(old, &self.server);
        old.delete();
    }

    #[cfg(feature = "websocket")]
    fn stream_url(&self) -> Option<String> {
        self.ws.borrow().as_ref().map(|ws| ws.url().to_string())
    }

    #[cfg(not(feature = "websocket"))]
    fn stream_url(&self) -> Option<String> {
        None
    }

    /// Request the target to upload its configuration to the server.
    /// One can then use [`Target::config_data_hits`] to check that the client
    /// uploaded its configuration and that it matches the one passed as `expected_config_data`.
    ///
    /// # Examples
    ///
    /// ```
    /// use hawkbit_mock::ddi::ServerBuilder;
    /// use serde_json::json;
    ///
    /// let server = ServerBuilder::default().build();
    /// let target = server.add_target("Target1");
    /// let expected_config_data = json!({
    ///         "mode" : "merge",
    ///         "data" : {
    ///             "awesome" : "true",
    ///         }
    ///     });
    /// target.request_config(expected_config_data);
    ///
    /// // Client handles the request and upload its configuration
    /// //assert_eq!(target.config_data_hits(), 1);
    /// ```
    pub fn request_config(&self, expected_config_data: Value) {
        let config_path = self
            .server
            .url(format!("/DEFAULT/controller/v1/{}/configData", self.name));

        let config_data = self.server.mock(|when, then| {
            let when = when
                .method(PUT)
                .path(format!("/DEFAULT/controller/v1/{}/configData", self.name))
                .is_true(body_equals(expected_config_data));

            match &self.client_auth {
                ClientAuthorization::None => { /* do not require Authorization header */ }
                ClientAuthorization::TargetToken(key) => {
                    when.header("Authorization", format!("TargetToken {}", key));
                }
                ClientAuthorization::GatewayToken(key) => {
                    when.header("Authorization", format!("GatewayToken {}", key));
                }
            };

            then.status(200);
        });

        self.config_data.replace(Some(PendingAction {
            server: self.server.clone(),
            path: config_path,
            mock: config_data.id(),
        }));

        self.update_poll();
    }

    /// Push a deployment update to the target.
    /// One can then use [`Target::config_data_hits`] to check that the client
    /// retrieve the deployment details as expected.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::path::Path;
    /// use hawkbit_mock::ddi::{ChunkProtocol, ServerBuilder, DeploymentBuilder};
    /// use hawkbit::ddi::{Type, MaintenanceWindow};
    ///
    /// let server = ServerBuilder::default().build();
    /// let target = server.add_target("Target1");
    ///
    /// let deployment = DeploymentBuilder::new("10", Type::Forced, Type::Attempt)
    ///    .maintenance_window(MaintenanceWindow::Available)
    ///    .chunk(
    ///       ChunkProtocol::BOTH,
    ///       "app",
    ///       "1.0",
    ///        "some-chunk",
    ///        vec![(
    ///            Path::new("README.md").to_path_buf(),
    ///            "42cf69051362d8fa2883cc9b56799fa4",
    ///            "16da060b7ff443a6b3a7662ad21a9b3023c12627",
    ///            "5010fbc2769bfc655d15aa9a883703d5b19a320732d37f70703ab3e3b416a602",
    ///        )],
    ///   )
    ///    .build();
    /// target.push_deployment(deployment);
    ///
    /// // Client handles the update and fetch details
    /// //assert_eq!(target.deployment_hits(), 1);
    /// ```
    pub fn push_deployment(&self, deploy: Deployment) {
        if deploy.confirmation_required {
            let confirmation_path = self.server.url(format!(
                "/DEFAULT/controller/v1/{}/confirmationBase/{}",
                self.name, deploy.id
            ));

            let base_url = self.server.url("/download");
            let response = deploy.json(&base_url);

            let confirmation_mock = self.server.mock(|when, then| {
                let when = when.method(GET).path(format!(
                    "/DEFAULT/controller/v1/{}/confirmationBase/{}",
                    self.name, deploy.id
                ));

                match &self.client_auth {
                    ClientAuthorization::None => { /* do not require Authorization header */ }
                    ClientAuthorization::TargetToken(key) => {
                        when.header("Authorization", format!("TargetToken {}", key));
                    }
                    ClientAuthorization::GatewayToken(key) => {
                        when.header("Authorization", format!("GatewayToken {}", key));
                    }
                };

                then.respond_with(move |request| negotiated(request, &response));
            });

            self.deployment.replace(None);
            self.confirmation.replace(Some(PendingAction {
                server: self.server.clone(),
                path: confirmation_path,
                mock: confirmation_mock.id(),
            }));
        } else {
            let deploy_path = self.server.url(format!(
                "/DEFAULT/controller/v1/{}/deploymentBase/{}",
                self.name, deploy.id
            ));

            let base_url = self.server.url("/download");
            let response = deploy.json(&base_url);

            let deploy_mock = self.server.mock(|when, then| {
                let when = when.method(GET).path(format!(
                    "/DEFAULT/controller/v1/{}/deploymentBase/{}",
                    self.name, deploy.id
                ));

                match &self.client_auth {
                    ClientAuthorization::None => { /* do not require Authorization header */ }
                    ClientAuthorization::TargetToken(key) => {
                        when.header("Authorization", format!("TargetToken {}", key));
                    }
                    ClientAuthorization::GatewayToken(key) => {
                        when.header("Authorization", format!("GatewayToken {}", key));
                    }
                };

                then.respond_with(move |request| negotiated(request, &response));
            });

            // Serve the artifacts
            self.serve_artifacts(&deploy);

            self.confirmation.replace(None);
            self.deployment.replace(Some(PendingAction {
                server: self.server.clone(),
                path: deploy_path,
                mock: deploy_mock.id(),
            }));
        }

        self.update_poll();
    }

    fn serve_artifacts(&self, deploy: &Deployment) {
        for chunk in deploy.chunks.iter() {
            for (artifact, _md5, _sha1, _sha256) in chunk.artifacts.iter() {
                let file_name = artifact.file_name().unwrap().to_str().unwrap();
                let path = format!("/download/{}", file_name);

                if let Some(mock_fn) = &chunk.mock {
                    self.server.mock(mock_fn);
                } else {
                    self.server.mock(|when, then| {
                        let when = when.method(GET).path(path);

                        match &self.client_auth {
                            ClientAuthorization::None => { /* do not require Authorization header */
                            }
                            ClientAuthorization::TargetToken(key) => {
                                when.header("Authorization", format!("TargetToken {}", key));
                            }
                            ClientAuthorization::GatewayToken(key) => {
                                when.header("Authorization", format!("GatewayToken {}", key));
                            }
                        };

                        then.status(200).body_from_file(artifact.to_str().unwrap());
                    });
                }
            }
        }
    }

    /// Serve the WebSocket stream (`ddi-ws.v1+json`) of the target and advertise it in the poll reply.
    ///
    /// Messages pushed with the `ws_*` methods are sent to the connected client, and sent again
    /// after each reconnect until the client answered them.
    #[cfg(feature = "websocket")]
    pub fn enable_websocket(&self) {
        if self.ws.borrow().is_some() {
            return;
        }

        let authorization = match &self.client_auth {
            ClientAuthorization::None => None,
            ClientAuthorization::TargetToken(key) => Some(format!("TargetToken {}", key)),
            ClientAuthorization::GatewayToken(key) => Some(format!("GatewayToken {}", key)),
        };
        let path = format!("/{}/controller/v1/{}/stream", self.tenant, self.name);
        self.ws
            .replace(Some(crate::ws::WsServer::start(path, authorization)));

        self.update_poll();
    }

    #[cfg(feature = "websocket")]
    fn with_ws<T>(&self, f: impl FnOnce(&crate::ws::WsServer) -> T) -> T {
        let ws = self.ws.borrow();
        f(ws.as_ref()
            .expect("enable_websocket() must be called first"))
    }

    /// Push a deployment over the stream. Deployments requiring confirmation are pushed
    /// as confirmation request. The artifacts are still served over HTTP.
    #[cfg(feature = "websocket")]
    pub fn ws_push_deployment(&self, deploy: Deployment) {
        let base_url = self.server.url("/download");
        let body = deploy.json(&base_url);

        if deploy.confirmation_required {
            self.with_ws(|ws| ws.push("confirmationBase", body));
        } else {
            self.serve_artifacts(&deploy);
            self.with_ws(|ws| ws.push("deploymentBase", body));
        }
    }

    /// Push a cancel action with id `id` stopping the action `stop_id` over the stream.
    #[cfg(feature = "websocket")]
    pub fn ws_push_cancel(&self, id: &str, stop_id: &str) {
        let body = json!({ "id": id, "cancelAction": { "stopId": stop_id } });
        self.with_ws(|ws| ws.push("cancelAction", body));
    }

    /// Request the target to upload its configuration over the stream.
    #[cfg(feature = "websocket")]
    pub fn ws_request_config(&self) {
        self.with_ws(|ws| ws.push("configData", Value::Null));
    }

    /// Close the current stream connection with the given close code.
    #[cfg(feature = "websocket")]
    pub fn ws_close(&self, code: u16) {
        self.with_ws(|ws| ws.close(code));
    }

    /// The messages received from the client over the stream, without heartbeats and duplicates.
    #[cfg(feature = "websocket")]
    pub fn ws_received(&self) -> Vec<Value> {
        self.with_ws(|ws| ws.received())
    }

    /// Number of connections made by the client to the stream.
    #[cfg(feature = "websocket")]
    pub fn ws_connections(&self) -> usize {
        self.with_ws(|ws| ws.connections())
    }

    /// Number of messages the client resent although they were already received.
    #[cfg(feature = "websocket")]
    pub fn ws_duplicates(&self) -> usize {
        self.with_ws(|ws| ws.duplicates())
    }

    /// Whether the latest connection of the client to the stream uses the CBOR encoding.
    #[cfg(feature = "websocket")]
    pub fn ws_is_cbor(&self) -> bool {
        self.with_ws(|ws| ws.is_cbor())
    }

    /// Announce to new stream connections that files of at most `max_size` bytes per message can be
    /// uploaded. The uploads are applied as described in `doc/ddi-feedbackUpload.md`.
    #[cfg(feature = "ddi-ext")]
    pub fn ws_enable_upload(&self, max_size: u64) {
        self.with_ws(|ws| ws.enable_upload(max_size));
    }

    /// The content of a file uploaded over the stream to the action.
    #[cfg(feature = "ddi-ext")]
    pub fn ws_uploaded_file(&self, action: &str, file_name: &str) -> Option<Vec<u8>> {
        self.with_ws(|ws| ws.file(action, file_name))
    }

    /// Configure the server to expect deployment feedback from the target.
    /// One can then check the feedback has actually been received using
    /// `hits()` on the returned object.
    ///
    /// # Examples
    ///
    /// ```
    /// use hawkbit_mock::ddi::{ServerBuilder, DeploymentBuilder};
    /// use hawkbit::ddi::{Execution, Finished};
    /// use serde_json::json;
    ///
    /// let server = ServerBuilder::default().build();
    /// let target = server.add_target("Target1");
    /// let mut mock = target.expect_deployment_feedback(
    ///         "10",
    ///         Execution::Closed,
    ///         Finished::Success,
    ///         Some(json!({"awesome": true})),
    ///         Some(200),
    ///         vec!["Done"],
    ///     );
    /// assert_eq!(mock.hits(), 0);
    ///
    /// //Client send the feedback
    /// //assert_eq!(mock.hits(), 1);
    /// ```
    pub fn expect_deployment_feedback(
        &self,
        deployment_id: &str,
        execution: Execution,
        finished: Finished,
        progress: Option<serde_json::Value>,
        code: Option<i32>,
        details: Vec<&str>,
    ) -> Mock<'_> {
        self.server.mock(|when, then| {
            let mut expected = match progress {
                Some(progress) => json!({
                    "status": {
                        "result": {
                            "progress": progress,
                            "finished": finished
                        },
                        "execution": execution,
                        "details": details,
                    },
                }),
                None => json!({
                    "status": {
                        "result": {
                            "finished": finished
                        },
                        "execution": execution,
                        "details": details,
                    },
                }),
            };
            if let Some(code) = code {
                expected["status"]["code"] = json!(code);
            }

            let when = when
                .method(POST)
                .path(format!(
                    "/{}/controller/v1/{}/deploymentBase/{}/feedback",
                    self.tenant, self.name, deployment_id
                ))
                .is_true(body_includes(expected))
                .is_true(has_timestamp_and_no_id);

            match &self.client_auth {
                ClientAuthorization::None => { /* do not require Authorization header */ }
                ClientAuthorization::TargetToken(key) => {
                    when.header("Authorization", format!("TargetToken {}", key));
                }
                ClientAuthorization::GatewayToken(key) => {
                    when.header("Authorization", format!("GatewayToken {}", key));
                }
            };

            then.status(200);
        })
    }

    /// Configure the server to expect a file uploaded by the target for the deployment
    /// (DDI feedback upload extension), see `doc/ddi-feedbackUpload.md`.
    ///
    /// # Examples
    ///
    /// ```
    /// use hawkbit_mock::ddi::ServerBuilder;
    ///
    /// let server = ServerBuilder::default().build();
    /// let target = server.add_target("Target1");
    /// let mock = target.expect_feedback_upload("10", "update.log", "text/plain", b"done");
    /// assert_eq!(mock.calls(), 0);
    /// ```
    #[cfg(feature = "ddi-ext")]
    pub fn expect_feedback_upload(
        &self,
        deployment_id: &str,
        file_name: &str,
        content_type: &str,
        content: &[u8],
    ) -> Mock<'_> {
        let content = content.to_vec();

        self.server.mock(|when, then| {
            let when = when
                .method(PUT)
                .path(format!(
                    "/{}/controller/v1/{}/deploymentBase/{}/feedback/{}",
                    self.tenant, self.name, deployment_id, file_name
                ))
                .header("Content-Type", content_type)
                .is_true(move |request| request.body_ref() == content.as_slice());

            match &self.client_auth {
                ClientAuthorization::None => { /* do not require Authorization header */ }
                ClientAuthorization::TargetToken(key) => {
                    when.header("Authorization", format!("TargetToken {}", key));
                }
                ClientAuthorization::GatewayToken(key) => {
                    when.header("Authorization", format!("GatewayToken {}", key));
                }
            };

            then.status(200);
        })
    }

    /// Configure the server to expect confirmation feedback from the target.
    /// One can then check the feedback has actually been received using
    /// `hits()` on the returned object.
    ///
    /// # Examples
    ///
    /// ```
    /// use hawkbit_mock::ddi::{ServerBuilder, DeploymentBuilder};
    /// use hawkbit::ddi::ConfirmationResponse;
    /// use serde_json::json;
    ///
    /// let server = ServerBuilder::default().build();
    /// let target = server.add_target("Target1");
    /// let mut mock = target.expect_confirmation_feedback(
    ///         "10",
    ///         Some(200),
    ///         ConfirmationResponse::Confirmed,
    ///         vec!["Update accepted"],
    ///     );
    /// assert_eq!(mock.hits(), 0);
    ///
    /// //Client send the feedback
    /// //assert_eq!(mock.hits(), 1);
    /// ```
    pub fn expect_confirmation_feedback(
        &self,
        deployment_id: &str,
        code: Option<i32>,
        confirmation: ConfirmationResponse,
        details: Vec<&str>,
    ) -> Mock<'_> {
        self.server.mock(|when, then| {
            let expected = match code {
                Some(code) => json!({
                    "confirmation": confirmation,
                    "code": code,
                    "details": details,
                }),
                None => json!({
                    "confirmation": confirmation,
                    "details": details,
                }),
            };

            let when = when
                .method(POST)
                .path(format!(
                    "/{}/controller/v1/{}/confirmationBase/{}/feedback",
                    self.tenant, self.name, deployment_id
                ))
                .is_true(body_equals(expected));

            match &self.client_auth {
                ClientAuthorization::None => { /* do not require Authorization header */ }
                ClientAuthorization::TargetToken(key) => {
                    when.header("Authorization", format!("TargetToken {}", key));
                }
                ClientAuthorization::GatewayToken(key) => {
                    when.header("Authorization", format!("GatewayToken {}", key));
                }
            };

            then.status(200);
        })
    }

    /// Push a cancel action update to the target.
    /// One can then use [`Target::cancel_action_hits`] to check that the client
    /// fetched the details about the cancel action.
    ///
    /// # Examples
    ///
    /// ```
    /// use hawkbit_mock::ddi::ServerBuilder;
    ///
    /// let server = ServerBuilder::default().build();
    /// let target = server.add_target("Target1");
    /// target.cancel_action("5");
    ///
    /// // Client fetches details about the cancel action
    /// //assert_eq!(target.cancel_action_hits(), 1);
    /// ```
    pub fn cancel_action(&self, id: &str) {
        let cancel_path = self.server.url(format!(
            "/DEFAULT/controller/v1/{}/cancelAction/{}",
            self.name, id
        ));

        let response = json!({
            "id": id,
            "cancelAction": {
                "stopId": id
            }
        });

        let cancel_mock = self.server.mock(|when, then| {
            let when = when.method(GET).path(format!(
                "/DEFAULT/controller/v1/{}/cancelAction/{}",
                self.name, id
            ));

            match &self.client_auth {
                ClientAuthorization::None => { /* do not require Authorization header */ }
                ClientAuthorization::TargetToken(key) => {
                    when.header("Authorization", format!("TargetToken {}", key));
                }
                ClientAuthorization::GatewayToken(key) => {
                    when.header("Authorization", format!("GatewayToken {}", key));
                }
            };

            then.respond_with(move |request| negotiated(request, &response));
        });

        self.cancel_action.replace(Some(PendingAction {
            server: self.server.clone(),
            path: cancel_path,
            mock: cancel_mock.id(),
        }));

        self.update_poll();
    }

    /// Configure the server to expect cancel feedback from the target.
    /// One can then check the feedback has actually been received using
    /// `hits()` on the returned object.
    ///
    /// # Examples
    ///
    /// ```
    /// use hawkbit_mock::ddi::{ServerBuilder, DeploymentBuilder};
    /// use hawkbit::ddi::{Execution, Finished};
    /// use serde_json::json;
    ///
    /// let server = ServerBuilder::default().build();
    /// let target = server.add_target("Target1");
    /// target.cancel_action("10");
    ///
    /// let mut mock = target.expect_cancel_feedback(
    ///         "10",
    ///         Execution::Closed,
    ///         Finished::Success,
    ///         Some(200),
    ///         vec!["Cancelled"],
    ///     );
    /// assert_eq!(mock.hits(), 0);
    ///
    /// //Client send the feedback
    /// //assert_eq!(mock.hits(), 1);
    /// ```
    pub fn expect_cancel_feedback(
        &self,
        cancel_id: &str,
        execution: Execution,
        finished: Finished,
        code: Option<i32>,
        details: Vec<&str>,
    ) -> Mock<'_> {
        self.server.mock(|when, then| {
            let mut expected = json!({
                "status": {
                    "result": {
                        "finished": finished
                    },
                    "execution": execution,
                    "details": details,
                },
            });
            if let Some(code) = code {
                expected["status"]["code"] = json!(code);
            }

            let when = when
                .method(POST)
                .path(format!(
                    "/{}/controller/v1/{}/cancelAction/{}/feedback",
                    self.tenant, self.name, cancel_id
                ))
                .is_true(body_includes(expected))
                .is_true(has_timestamp_and_no_id);

            match &self.client_auth {
                ClientAuthorization::None => { /* do not require Authorization header */ }
                ClientAuthorization::TargetToken(key) => {
                    when.header("Authorization", format!("TargetToken {}", key));
                }
                ClientAuthorization::GatewayToken(key) => {
                    when.header("Authorization", format!("GatewayToken {}", key));
                }
            };

            then.status(200);
        })
    }

    /// Return the number of times the poll API has been called by the client.
    pub fn poll_hits(&self) -> usize {
        let mock = Mock::new(self.poll.get(), &self.server);
        mock.calls()
    }

    /// Return the number of times the target configuration has been uploaded by the client.
    pub fn config_data_hits(&self) -> usize {
        self.config_data.borrow().as_ref().map_or(0, |m| {
            let mock = Mock::new(m.mock, &self.server);
            mock.calls()
        })
    }

    /// Return the number of times the deployment details have been fetched by the client.
    pub fn deployment_hits(&self) -> usize {
        self.deployment.borrow().as_ref().map_or(0, |m| {
            let mock = Mock::new(m.mock, &self.server);
            mock.calls()
        })
    }

    /// Return the number of times the confirmation details have been fetched by the client.
    pub fn confirmation_hits(&self) -> usize {
        self.confirmation.borrow().as_ref().map_or(0, |m| {
            let mock = Mock::new(m.mock, &self.server);
            mock.calls()
        })
    }

    /// Return the number of times the cancel action URL has been fetched by the client.
    pub fn cancel_action_hits(&self) -> usize {
        self.cancel_action.borrow().as_ref().map_or(0, |m| {
            let mock = Mock::new(m.mock, &self.server);
            mock.calls()
        })
    }
}

struct PendingAction {
    server: Rc<MockServer>,
    mock: usize,
    path: String,
}

impl Drop for PendingAction {
    fn drop(&mut self) {
        let mut mock = Mock::new(self.mock, &self.server);
        mock.delete();
    }
}

/// Builder of [`Deployment`].
pub struct DeploymentBuilder {
    id: String,
    confirmation_required: bool,
    download_type: Type,
    update_type: Type,
    maintenance_window: Option<MaintenanceWindow>,
    chunks: Vec<Chunk>,
}

/// A pending deployment update pushed to the target.
pub struct Deployment {
    /// The id of the deployment
    pub id: String,
    confirmation_required: bool,
    download_type: Type,
    update_type: Type,
    maintenance_window: Option<MaintenanceWindow>,
    chunks: Vec<Chunk>,
}

impl DeploymentBuilder {
    /// Start building a new [`Deployment`].
    pub fn new(id: &str, download_type: Type, update_type: Type) -> Self {
        Self {
            id: id.to_string(),
            confirmation_required: false,
            download_type,
            update_type,
            maintenance_window: None,
            chunks: Vec::new(),
        }
    }

    /// Set whether the deployment requires confirmation from the target before downloading.
    pub fn confirmation_required(self, confirmation_required: bool) -> Self {
        let mut builder = self;
        builder.confirmation_required = confirmation_required;
        builder
    }

    /// Set the maintenance window status of the deployment.
    pub fn maintenance_window(self, maintenance_window: MaintenanceWindow) -> Self {
        let mut builder = self;
        builder.maintenance_window = Some(maintenance_window);
        builder
    }

    /// Add a new software chunk to the deployment.
    /// # Arguments
    /// * `protocol`: The protocols over which chunks are downloadable
    /// * `part`: the type of chunk, e.g. `firmware`, `bundle`, `app`
    /// * `version`: software version of the chunk
    /// * `name`: name of the chunk
    /// * `artifacts`: a [`Vec`] of tuples containing:
    ///   * the local path of the file;
    ///   * the `md5sum` of the file;
    ///   * the `sha1sum` of the file;
    ///   * the `sha256sum` of the file.
    pub fn chunk(
        self,
        protocol: ChunkProtocol,
        part: &str,
        version: &str,
        name: &str,
        artifacts: Vec<(PathBuf, &str, &str, &str)>,
    ) -> Self {
        let mut builder = self;

        let artifacts = artifacts
            .into_iter()
            .map(|(path, md5, sha1, sha256)| {
                assert!(path.exists());
                (path, md5.to_string(), sha1.to_string(), sha256.to_string())
            })
            .collect();

        let chunk = Chunk {
            protocol,
            part: part.to_string(),
            version: version.to_string(),
            name: name.to_string(),
            artifacts,
            mock: None,
            metadata: None,
        };
        builder.chunks.push(chunk);

        builder
    }

    /// Add a new software chunk to the deployment.
    /// # Arguments
    /// * `protocol`: The protocols over which chunks are downloadable
    /// * `part`: the type of chunk, e.g. `firmware`, `bundle`, `app`
    /// * `version`: software version of the chunk
    /// * `name`: name of the chunk
    /// * `artifacts`: a [`Vec`] of tuples containing:
    ///   * the local path of the file;
    ///   * the `md5sum` of the file;
    ///   * the `sha1sum` of the file;
    ///   * the `sha256sum` of the file.
    /// * `metadata`: a [`Vec`] of pairs containing:
    ///   * the key of the metadata;
    ///   * the value of the metadata.
    pub fn chunk_with_metadata(
        self,
        protocol: ChunkProtocol,
        part: &str,
        version: &str,
        name: &str,
        artifacts: Vec<(PathBuf, &str, &str, &str)>,
        metadata: Vec<(String, String)>,
    ) -> Self {
        let mut builder = self;

        let artifacts = artifacts
            .into_iter()
            .map(|(path, md5, sha1, sha256)| {
                assert!(path.exists());
                (path, md5.to_string(), sha1.to_string(), sha256.to_string())
            })
            .collect();

        let chunk = Chunk {
            protocol,
            part: part.to_string(),
            version: version.to_string(),
            name: name.to_string(),
            artifacts,
            metadata: Some(
                metadata
                    .into_iter()
                    .map(|(key, value)| Metadata { key, value })
                    .collect(),
            ),
            mock: None,
        };
        builder.chunks.push(chunk);

        builder
    }

    /// Add a new software chunk to the deployment.
    /// # Arguments
    /// * `protocol`: The protocols over which chunks are downloadable
    /// * `part`: the type of chunk, e.g. `firmware`, `bundle`, `app`
    /// * `version`: software version of the chunk
    /// * `name`: name of the chunk
    /// * `artifacts`: a [`Vec`] of tuples containing:
    ///   * the local path of the file;
    ///   * the `md5sum` of the file;
    ///   * the `sha1sum` of the file;
    ///   * the `sha256sum` of the file.
    /// * `mock`: a custom mock function that is used to create the mock
    ///   for the download endpoint.
    pub fn chunk_with_mock(
        self,
        protocol: ChunkProtocol,
        part: &str,
        version: &str,
        name: &str,
        artifacts: Vec<(PathBuf, &str, &str, &str)>,
        mock: Box<dyn Fn(When, Then)>,
    ) -> Self {
        let mut builder = self;

        let artifacts = artifacts
            .into_iter()
            .map(|(path, md5, sha1, sha256)| {
                assert!(path.exists());
                (path, md5.to_string(), sha1.to_string(), sha256.to_string())
            })
            .collect();

        let chunk = Chunk {
            protocol,
            part: part.to_string(),
            version: version.to_string(),
            name: name.to_string(),
            artifacts,
            mock: Some(mock),
            metadata: None,
        };
        builder.chunks.push(chunk);

        builder
    }

    /// Create the [`Deployment`].
    pub fn build(self) -> Deployment {
        Deployment {
            id: self.id,
            confirmation_required: self.confirmation_required,
            download_type: self.download_type,
            update_type: self.update_type,
            maintenance_window: self.maintenance_window,
            chunks: self.chunks,
        }
    }
}

/// Protocol(s) over which chunks are served
pub enum ChunkProtocol {
    /// Both http and https
    BOTH,
    /// Http only
    HTTP,
    /// Https only
    HTTPS,
}

impl ChunkProtocol {
    /// Return whether the http protocol is used for downloads
    pub fn http(&self) -> bool {
        matches!(self, Self::BOTH | Self::HTTP)
    }

    /// Return whether the https protocol is used for downloads
    pub fn https(&self) -> bool {
        matches!(self, Self::BOTH | Self::HTTPS)
    }
}

/// Key-value pair of metadata of a software set
pub struct Metadata {
    key: String,
    value: String,
}

impl Metadata {
    fn json(&self) -> serde_json::Value {
        json!({
            "key": self.key,
            "value": self.value,
        })
    }
}

/// Software chunk of an update.
pub struct Chunk {
    protocol: ChunkProtocol,
    part: String,
    version: String,
    name: String,
    artifacts: Vec<(PathBuf, String, String, String)>, // (path, md5, sha1, sha256)
    metadata: Option<Vec<Metadata>>,
    mock: Option<Box<dyn Fn(When, Then)>>,
}

impl Chunk {
    fn json(&self, base_url: &str) -> serde_json::Value {
        let artifacts: Vec<serde_json::Value> = self
            .artifacts
            .iter()
            .map(|(path, md5, sha1, sha256)| {
                let meta = path.metadata().unwrap();
                let file_name = path.file_name().unwrap().to_str().unwrap();
                let download_url = format!("{}/{}", base_url, file_name);
                // TODO: the md5 url is not served by the http server
                let md5_url = format!("{}.MD5SUM", download_url);

                let mut links = serde_json::Map::new();

                if self.protocol.https() {
                    links.insert("download".to_string(), json!({ "href": download_url }));
                    links.insert("md5sum".to_string(), json!({ "href": md5_url }));
                }
                if self.protocol.http() {
                    links.insert("download-http".to_string(), json!({ "href": download_url }));
                    links.insert("md5sum-http".to_string(), json!({ "href": md5_url }));
                }

                json!({
                    "filename": file_name,
                    "hashes": {
                        "sha1": sha1,
                        "md5": md5,
                        "sha256": sha256,
                    },
                    "size": meta.len(),
                    "_links": links,
                })
            })
            .collect();

        let mut result = json!({
            "part": self.part,
            "version": self.version,
            "name": self.name,
            "artifacts": artifacts,
        });

        if let Some(metadata) = &self.metadata {
            let metadata: Vec<serde_json::Value> = metadata.iter().map(|m| m.json()).collect();
            result
                .as_object_mut()
                .unwrap()
                .insert("metadata".to_string(), json!(metadata));
        }

        result
    }
}

impl Deployment {
    fn json(&self, base_url: &str) -> serde_json::Value {
        let chunks: Vec<serde_json::Value> = self.chunks.iter().map(|c| c.json(base_url)).collect();

        let mut j = if self.confirmation_required {
            json!({
                "id": self.id,
                "confirmation": {
                    "download": self.download_type,
                    "update": self.update_type,
                    "chunks": chunks,
                }
            })
        } else {
            json!({
                "id": self.id,
                "deployment": {
                    "download": self.download_type,
                    "update": self.update_type,
                    "chunks": chunks,
                }
            })
        };

        if let Some(maintenance_window) = &self.maintenance_window {
            let d = j
                .get_mut(if self.confirmation_required {
                    "confirmation"
                } else {
                    "deployment"
                })
                .unwrap()
                .as_object_mut()
                .unwrap();
            d.insert("maintenanceWindow".to_string(), json!(maintenance_window));
        }

        j
    }
}
