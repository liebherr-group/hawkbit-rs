// Copyright 2026, Liebherr Digital Development Center GmbH.
// SPDX-License-Identifier: MIT OR Apache-2.0

// Transport shared by all DDI requests: the HTTP connection, the JSON and CBOR encodings
// and the WebSocket state

use reqwest::header::HeaderMap;
#[cfg(feature = "cbor")]
use reqwest::header::{ACCEPT, CONTENT_TYPE};
use reqwest::{IntoUrl, RequestBuilder, Response};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::ddi::client::Error;
#[cfg(feature = "websocket")]
use crate::ddi::websocket::{SharedStore, WsState};

/// Encoding of the DDI requests sent by the client and of the replies it asks for.
///
/// Replies are always decoded according to the `Content-Type` sent by the server.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ContentType {
    /// `application/json`
    #[default]
    Json,
    /// `application/cbor`
    #[cfg(feature = "cbor")]
    Cbor,
}

/// A wrapper around the `reqwest::Client` that handles different content types
/// for DDI requests/responses. If the content type is CBOR (feature cbor), it
/// sets the appropriate headers and handles the CBOR encoding / decoding of the
/// request body.
///
/// With the `websocket` feature it also holds the WebSocket state, shared by all clones.
#[derive(Debug, Clone)]
pub(crate) struct Transport {
    client: reqwest::Client,
    content_type: ContentType,
    #[cfg(feature = "websocket")]
    ws: std::sync::Arc<WsState>,
}

#[cfg(test)]
impl Default for Transport {
    fn default() -> Self {
        Self::new(reqwest::Client::new(), ContentType::default())
    }
}

impl Transport {
    pub(crate) fn new(client: reqwest::Client, content_type: ContentType) -> Self {
        Self {
            client,
            content_type,
            #[cfg(feature = "websocket")]
            ws: std::sync::Arc::new(WsState::new(HeaderMap::new())),
        }
    }

    /// Set the default headers of the HTTP client, used to open the WebSocket stream.
    #[cfg(feature = "websocket")]
    pub(crate) fn with_ws_headers(mut self, headers: HeaderMap) -> Self {
        self.ws = std::sync::Arc::new(WsState::new(headers));
        self
    }

    #[cfg(feature = "websocket")]
    pub(crate) fn ws(&self) -> &WsState {
        &self.ws
    }

    #[cfg(feature = "websocket")]
    pub(crate) fn store(&self) -> &SharedStore {
        &self.ws.store
    }

    /// A GET request for a DDI document.
    pub(crate) fn get(&self, url: impl IntoUrl) -> RequestBuilder {
        let request = self.client.get(url);
        match self.content_type {
            ContentType::Json => request,
            #[cfg(feature = "cbor")]
            ContentType::Cbor => request.header(ACCEPT, "application/cbor"),
        }
    }

    /// A GET request for an artifact, which is not a DDI document.
    pub(crate) fn download(&self, url: impl IntoUrl) -> RequestBuilder {
        self.client.get(url)
    }

    /// A PUT request with a DDI document as body.
    pub(crate) fn put<T: Serialize>(
        &self,
        url: impl IntoUrl,
        body: &T,
    ) -> Result<RequestBuilder, Error> {
        self.with_body(self.client.put(url), body)
    }

    /// A POST request with a DDI document as body.
    pub(crate) fn post<T: Serialize>(
        &self,
        url: impl IntoUrl,
        body: &T,
    ) -> Result<RequestBuilder, Error> {
        self.with_body(self.client.post(url), body)
    }

    fn with_body<T: Serialize>(
        &self,
        request: RequestBuilder,
        body: &T,
    ) -> Result<RequestBuilder, Error> {
        match self.content_type {
            ContentType::Json => Ok(request.json(body)),
            #[cfg(feature = "cbor")]
            ContentType::Cbor => {
                let mut buf = Vec::new();
                ciborium::into_writer(body, &mut buf).map_err(|e| Error::Cbor(e.to_string()))?;
                Ok(request.header(CONTENT_TYPE, "application/cbor").body(buf))
            }
        }
    }
}

/// Whether the `Content-Type` of a reply is CBOR.
#[cfg(feature = "cbor")]
pub(crate) fn is_cbor(headers: &HeaderMap) -> bool {
    matches!(
        headers.get(reqwest::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
        Some(v) if v.to_ascii_lowercase().contains("cbor")
    )
}

/// Decode a reply according to its `Content-Type`.
pub(crate) async fn decode<T: DeserializeOwned>(reply: Response) -> Result<T, Error> {
    #[cfg(feature = "cbor")]
    if is_cbor(reply.headers()) {
        let body = reply.bytes().await?;
        return ciborium::from_reader(&body[..]).map_err(|e| Error::Cbor(e.to_string()));
    }

    Ok(reply.json().await?)
}

/// Decode the body of an error reply.
pub(crate) fn decode_error_body<T: DeserializeOwned>(
    headers: &HeaderMap,
    body: &[u8],
) -> Option<T> {
    #[cfg(feature = "cbor")]
    if is_cbor(headers) {
        return ciborium::from_reader(body).ok();
    }

    let _ = headers;
    serde_json::from_slice(body).ok()
}
