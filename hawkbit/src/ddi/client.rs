// Copyright 2020, Collabora Ltd.
// SPDX-License-Identifier: MIT OR Apache-2.0

use std::collections::HashMap;
use std::convert::TryInto;
use std::fmt;

use reqwest::header::RETRY_AFTER;
use reqwest::{Identity, Response, StatusCode};
use serde::Deserialize;
use std::fs::File;
use std::io::Read;
use std::path::PathBuf;
use std::time::Duration;
use thiserror::Error;
#[cfg(feature = "websocket")]
use tokio::sync::MutexGuard;
use url::Url;

use crate::ddi::poll;
use crate::ddi::transport::{decode, decode_error_body, ContentType, Transport};
#[cfg(feature = "websocket")]
use crate::ddi::websocket::{ServerEvent, Session, WebsocketError};

/// [Direct Device Integration](https://www.eclipse.org/hawkbit/apis/ddi_api/) client.
#[derive(Debug, Clone)]
pub struct Client {
    client: Transport,
}

/// The method of Authorization for the client and the secret authentification token.
#[derive(Debug, Clone)]
pub enum ClientAuthorization {
    /// use a target token that is unique per target
    TargetToken(String),
    /// use a common gateway token for all targets
    GatewayToken(String),
    /// do not send an authorization header
    None,
}

/// DDI errors
#[non_exhaustive]
#[derive(Error, Debug)]
pub enum Error {
    /// URL error
    #[error("Could not parse url")]
    ParseUrlError(#[from] url::ParseError),
    /// Token error
    #[error("Invalid token format")]
    InvalidToken(#[from] reqwest::header::InvalidHeaderValue),
    /// HTTP error
    #[error(transparent)]
    ReqwestError(#[from] reqwest::Error),
    /// The server replied with an error status
    #[error("{0}")]
    Server(Box<ServerError>),
    /// Error encoding or decoding CBOR
    #[cfg(feature = "cbor")]
    #[error("CBOR error: {0}")]
    Cbor(String),
    /// Error parsing sleep field from server
    #[error("Failed to parse polling sleep")]
    InvalidSleep,
    /// Config data without any entry
    #[error("Config data must contain at least one entry")]
    EmptyConfigData,
    /// IO error
    #[error("IO error {0}")]
    Io(#[from] std::io::Error),
    /// Invalid checksum
    #[cfg(feature = "hash-digest")]
    #[error("Invalid Checksum")]
    ChecksumError(crate::ddi::deployment_base::ChecksumType),
    /// The server did not provide the checksum to verify against
    #[cfg(feature = "hash-digest")]
    #[error("No {0} checksum provided by the server")]
    MissingChecksum(crate::ddi::deployment_base::ChecksumType),
    /// The server did not provide a usable download link for the artifact
    #[error("No download link provided for the artifact")]
    MissingDownloadLink,
    /// WebSocket stream error
    #[cfg(feature = "websocket")]
    #[error(transparent)]
    Websocket(#[from] WebsocketError),
    /// The name of a file to upload is empty or contains path separators or control characters
    #[cfg(feature = "ddi-ext")]
    #[error("Invalid file name")]
    InvalidFileName,
}

impl Client {
    /// Create a new DDI client from a pre-configured `reqwest::ClientBuilder`.
    ///
    /// # Arguments
    /// * `url`: the URL of the hawkBit server, such as `http://my-server.com:8080`
    /// * `tenant`: the server tenant
    /// * `controller_id`: the id of the controller
    /// * `authorization`: the authorization method and secret authentification token of the controller
    /// * `client_builder`: a pre-configured `reqwest::ClientBuilder` instance
    /// * `content_type`: the encoding of the requests and of the replies asked from the server
    pub fn new_from_client_builder(
        url: &str,
        tenant: &str,
        controller_id: &str,
        authorization: ClientAuthorization,
        client_builder: reqwest::ClientBuilder,
        content_type: ContentType,
    ) -> Result<Self, Error> {
        ClientBuilder::new(url, tenant, controller_id)
            .authorization(authorization)
            .reqwest_builder(client_builder)
            .content_type(content_type)
            .build()
    }

    /// Create a [`ClientBuilder`] to configure a new DDI client.
    ///
    /// # Arguments
    /// * `url`: the URL of the hawkBit server, such as `http://my-server.com:8080`
    /// * `tenant`: the server tenant
    /// * `controller_id`: the id of the controller
    pub fn builder(url: &str, tenant: &str, controller_id: &str) -> ClientBuilder {
        ClientBuilder::new(url, tenant, controller_id)
    }

    /// Poll the server for updates
    pub async fn poll(&self) -> Result<poll::Reply, Error> {
        let reply = check_status(
            self.client
                .get(self.client.base_url().clone())
                .send()
                .await?,
        )
        .await?;

        let reply = decode::<poll::ReplyInternal>(reply).await?;
        Ok(poll::Reply::new(reply, self.client.clone()))
    }

    /// Wait for the next event pushed by the server over the WebSocket stream.
    ///
    /// If no stream is open yet, the server is polled to find the stream link and a connection
    /// is established. Feedback sent through the returned request objects goes over the stream.
    ///
    /// When the stream is closed an error is returned (see [`WebsocketError::StreamClosed`]). The
    /// next call opens a new connection and resends the feedback the server did not acknowledge yet.
    /// It is up to the caller to back off between attempts and to fall back to [`Client::poll`].
    ///
    /// This method is cancel safe.
    #[cfg(feature = "websocket")]
    pub async fn wait_for_update(&self) -> Result<ServerEvent, Error> {
        let mut guard = self.get_session().await?;
        let Some(session) = guard.as_mut() else {
            return Err(WebsocketError::StreamClosed(None).into());
        };

        loop {
            match session.next().await {
                Ok(message) => {
                    let event = ServerEvent::from_message(message, self.client.clone());
                    if let Some(event) = event {
                        return Ok(event);
                    }
                }
                Err(e) => {
                    *guard = None;
                    return Err(e.into());
                }
            }
        }
    }

    /// Check if there is an event available from the server over the WebSocket
    /// stream. If this returns true, a call to [`Client::wait_for_update`] will
    /// not block.
    #[cfg(feature = "websocket")]
    pub async fn has_event(&self) -> Result<bool, Error> {
        let mut guard = self.get_session().await?;
        let Some(session) = guard.as_mut() else {
            return Ok(false);
        };
        Ok(session.has_next())
    }

    /// Ask the server to (re)send all pending requests.
    #[cfg(feature = "websocket")]
    pub fn poll_ws(&self) {
        self.client.store().poll();
    }

    #[cfg(feature = "websocket")]
    async fn get_session(&self) -> Result<MutexGuard<'_, Option<Session>>, Error> {
        let ws = self.client.ws();
        let mut guard = ws.session.lock().await;

        if guard.is_none() {
            let url = self
                .poll()
                .await?
                .stream_url()
                .ok_or(WebsocketError::NoStream)?;
            let session = Session::connect(
                &url,
                &ws.headers,
                &ws.epoch,
                ws.store.clone(),
                self.client.content_type(),
            )
            .await?;
            *guard = Some(session);
        }

        Ok(guard)
    }
}

/// Builder of [`Client`], see [`Client::builder`].
///
/// By default, no authorization header is sent, the requests are encoded as JSON and no
/// certificates or timeouts are configured.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use hawkbit::ddi::{Client, ClientAuthorization};
///
/// let client = Client::builder("http://localhost:8080", "DEFAULT", "Target1")
///     .authorization(ClientAuthorization::TargetToken("secret".to_string()))
///     .timeout(Duration::from_secs(30))
///     .build();
/// assert!(client.is_ok());
/// ```
#[derive(Debug)]
pub struct ClientBuilder {
    url: String,
    tenant: String,
    controller_id: String,
    authorization: ClientAuthorization,
    server_cert: Option<PathBuf>,
    client_cert: Option<PathBuf>,
    timeout: Option<Duration>,
    content_type: ContentType,
    client_builder: reqwest::ClientBuilder,
}

impl ClientBuilder {
    /// Create a new builder, see [`Client::builder`].
    pub fn new(url: &str, tenant: &str, controller_id: &str) -> Self {
        Self {
            url: url.to_string(),
            tenant: tenant.to_string(),
            controller_id: controller_id.to_string(),
            authorization: ClientAuthorization::None,
            server_cert: None,
            client_cert: None,
            timeout: None,
            content_type: ContentType::default(),
            client_builder: reqwest::Client::builder(),
        }
    }

    /// Set the authorization method and secret authentification token of the controller.
    pub fn authorization(mut self, authorization: ClientAuthorization) -> Self {
        self.authorization = authorization;
        self
    }

    /// Set the path to the server's certificate file, HTTPS is then required.
    pub fn server_cert(mut self, path: impl Into<PathBuf>) -> Self {
        self.server_cert = Some(path.into());
        self
    }

    /// Set the path to the client's certificate file.
    pub fn client_cert(mut self, path: impl Into<PathBuf>) -> Self {
        self.client_cert = Some(path.into());
        self
    }

    /// Set the connect and read timeout of the client.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Set the encoding of the requests and of the replies asked from the server.
    pub fn content_type(mut self, content_type: ContentType) -> Self {
        self.content_type = content_type;
        self
    }

    /// Start from a pre-configured `reqwest::ClientBuilder`, the other settings are applied on top of it.
    pub fn reqwest_builder(mut self, client_builder: reqwest::ClientBuilder) -> Self {
        self.client_builder = client_builder;
        self
    }

    /// Create the [`Client`].
    pub fn build(self) -> Result<Client, Error> {
        let Self {
            url,
            tenant,
            controller_id,
            authorization,
            server_cert,
            client_cert,
            timeout,
            content_type,
            mut client_builder,
        } = self;

        if let Some(cert_file) = client_cert {
            let mut buf = Vec::new();
            File::open(cert_file)?.read_to_end(&mut buf)?;
            let identity = Identity::from_pem(&buf)?;
            client_builder = client_builder.identity(identity);
        }

        // Set the server certificate if provided
        if let Some(cert_file) = server_cert {
            let mut buf = Vec::new();
            File::open(&cert_file)?.read_to_end(&mut buf)?;

            if cert_file.extension().is_some_and(|e| e == "crt") {
                let certs = reqwest::Certificate::from_pem_bundle(&buf)?;
                client_builder = client_builder.tls_certs_only(certs);
            } else {
                let cert = reqwest::Certificate::from_pem(&buf)?;
                client_builder = client_builder.tls_certs_only(vec![cert]);
            }

            client_builder = client_builder.https_only(true);
        }

        // Add timeouts to all connections
        if let Some(timeout) = timeout {
            client_builder = client_builder
                .connect_timeout(timeout)
                .read_timeout(timeout);
        }

        let host: Url = url.parse()?;
        let path = format!("{}/controller/v1/{}", tenant, controller_id);
        let base_url = host.join(&path)?;

        let mut headers = reqwest::header::HeaderMap::new();
        match authorization {
            ClientAuthorization::TargetToken(key_token) => {
                headers.insert(
                    reqwest::header::AUTHORIZATION,
                    format!("TargetToken {key_token}").try_into()?,
                );
            }
            ClientAuthorization::GatewayToken(key_token) => {
                headers.insert(
                    reqwest::header::AUTHORIZATION,
                    format!("GatewayToken {key_token}").try_into()?,
                );
            }
            ClientAuthorization::None => {
                // no authorization header needed
            }
        }

        #[cfg(feature = "websocket")]
        let ws_headers = headers.clone();
        let client = client_builder
            .default_headers(headers)
            .connection_verbose(true)
            .build()?;
        let transport = Transport::new(client, content_type, base_url);
        #[cfg(feature = "websocket")]
        let transport = transport.with_ws_headers(ws_headers);
        Ok(Client { client: transport })
    }
}

/// Error details sent by the server, see `ExceptionInfo` in the DDI API.
#[derive(Debug, Clone, Deserialize)]
pub struct ExceptionInfo {
    #[serde(rename = "exceptionClass")]
    exception_class: Option<String>,
    #[serde(rename = "errorCode")]
    error_code: Option<String>,
    message: Option<String>,
    info: Option<HashMap<String, serde_json::Value>>,
}

impl ExceptionInfo {
    /// The class of the exception on the server.
    pub fn exception_class(&self) -> Option<&str> {
        self.exception_class.as_deref()
    }

    /// The hawkBit error code, such as `hawkbit.server.error.repo.entitiyNotFound`.
    pub fn error_code(&self) -> Option<&str> {
        self.error_code.as_deref()
    }

    /// The error message.
    pub fn message(&self) -> Option<&str> {
        self.message.as_deref()
    }

    /// Additional information about the error.
    pub fn info(&self) -> Option<&HashMap<String, serde_json::Value>> {
        self.info.as_ref()
    }
}

/// An error status (4xx or 5xx) replied by the server.
///
/// A `429 Too Many Requests` is reported the same way, so that callers can implement a retry
/// policy, see [`ServerError::retry_after`].
#[derive(Debug, Clone)]
pub struct ServerError {
    status: StatusCode,
    info: Option<ExceptionInfo>,
    body: String,
    retry_after: Option<Duration>,
}

impl ServerError {
    /// The HTTP status code of the reply.
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// The error details, if the server sent a JSON body in the `ExceptionInfo` format.
    pub fn info(&self) -> Option<&ExceptionInfo> {
        self.info.as_ref()
    }

    /// The raw body of the reply (limited to the first 64 KiB), empty if it is not valid UTF-8 text.
    pub fn body(&self) -> &str {
        &self.body
    }

    /// The delay requested by the server in the `Retry-After` header (in seconds), if any.
    pub fn retry_after(&self) -> Option<Duration> {
        self.retry_after
    }
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Server replied with {}", self.status)?;

        let message = self.info.as_ref().and_then(|i| i.message());
        match (message, self.body.trim()) {
            (Some(message), _) => write!(f, ": {}", message)?,
            (None, body) if !body.is_empty() => {
                write!(f, ": {}", body.chars().take(200).collect::<String>())?
            }
            _ => (),
        }

        if let Some(code) = self.info.as_ref().and_then(|i| i.error_code()) {
            write!(f, " ({})", code)?;
        }
        Ok(())
    }
}

const MAX_ERROR_BODY: usize = 64 * 1024;

/// Turn error statuses into [`Error::Server`], keeping the details sent by the server.
pub(crate) async fn check_status(mut reply: Response) -> Result<Response, Error> {
    let status = reply.status();
    if !status.is_client_error() && !status.is_server_error() {
        return Ok(reply);
    }

    let retry_after = reply
        .headers()
        .get(RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(Duration::from_secs);

    let headers = reply.headers().clone();

    // Best effort, the status is the important part
    let mut body = Vec::new();
    while body.len() < MAX_ERROR_BODY {
        match reply.chunk().await {
            Ok(Some(chunk)) => {
                let remaining = MAX_ERROR_BODY - body.len();
                body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
            }
            _ => break,
        }
    }

    Err(Error::Server(Box::new(ServerError {
        status,
        info: decode_error_body(&headers, &body),
        body: String::from_utf8(body).unwrap_or_default(),
        retry_after,
    })))
}
