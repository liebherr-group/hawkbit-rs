// Copyright 2020, Collabora Ltd.
// SPDX-License-Identifier: MIT OR Apache-2.0

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use url::Url;

use crate::ddi::client::{check_status, Error};
use crate::ddi::transport::Transport;
#[cfg(feature = "websocket")]
use crate::ddi::websocket::{MessageType, ServerMessage};

#[derive(Debug, Deserialize)]
pub struct Link {
    href: Option<String>,
    // Only set when the links are a list
    rel: Option<String>,
}

impl Link {
    pub(crate) fn href(&self) -> Option<&str> {
        self.href.as_deref()
    }
}

/// The links of a DDI document.
///
/// The spec describes `_links` as an object mapping the relation names to links for every
/// encoding. hawkBit follows it for JSON, but its CBOR replies have a `links` list of links
/// carrying their relation in a `rel` field instead (checked with hawkBit 0.3.0 and 1.2.1).
/// Both representations are accepted.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub(crate) enum LinkRepr {
    Map(HashMap<String, Option<Link>>),
    List(Vec<Link>),
}

impl LinkRepr {
    /// The `href` of the link named `name`, links without `href` are ignored.
    pub(crate) fn href(&self, name: &str) -> Option<&str> {
        match self {
            LinkRepr::Map(map) => map.get(name)?.as_ref()?.href(),
            LinkRepr::List(list) => list
                .iter()
                .find(|link| link.rel.as_deref() == Some(name))?
                .href(),
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "lowercase")]
/// Sent by the target to the server informing it about the execution state of a pending request,
/// see the [DDI API reference](https://www.eclipse.org/hawkbit/apis/ddi_api/) for details.
pub enum Execution {
    /// Target completes the action either with `Finished::Success` or `Finished::Failure` as result.
    Closed,
    /// This can be used by the target to inform that it is working on the action.
    Proceeding,
    /// This is send by the target as confirmation of a cancellation request by the update server.
    Canceled,
    /// This can be used by the target to inform that it scheduled on the action.
    Scheduled,
    /// This is send by the target in case an update of a cancellation is rejected, i.e. cannot be fulfilled at this point in time.
    Rejected,
    /// This can be used by the target to inform that it continued to work on the action.
    Resumed,
    /// This can be used to inform the server that the target finished downloading the artifact.
    Downloaded,
    /// This can be used to inform the server that the target is downloading the artifact.
    Download,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "lowercase")]
/// Status of a pending operation
pub enum Finished {
    /// Operation succeeded
    Success,
    /// Operation failed
    Failure,
    /// Operation is still in-progress
    None,
}

#[derive(Debug, Serialize, Clone, Copy, PartialEq)]
/// Progress assumption of the device (currently not supported by the server).
pub struct Progress {
    /// Achieved amount
    pub cnt: i32,
    /// Maximum levels
    #[serde(skip_serializing_if = "Option::is_none")]
    pub of: Option<i32>,
}

/// Where a feedback is sent to.
pub(crate) enum Address<'a> {
    /// The URL of the action, the feedback is posted to its `feedback` resource.
    Url(&'a str),
    /// Over the stream, as the answer to a message of the server.
    #[cfg(feature = "websocket")]
    Reply(&'a ServerMessage),
    /// Over the stream, for the action with this id.
    #[cfg(feature = "websocket")]
    Action { kind: MessageType, id: &'a str },
}

pub(crate) async fn send_feedback<T: Serialize>(
    client: &Transport,
    address: Address<'_>,
    body: &T,
) -> Result<(), Error> {
    match address {
        Address::Url(url) => {
            let mut url: Url = url.parse()?;
            {
                let mut paths = url
                    .path_segments_mut()
                    .map_err(|_| url::ParseError::SetHostOnCannotBeABaseUrl)?;
                paths.push("feedback");
            }
            url.set_query(None);

            let reply = client.post(url.to_string(), body)?.send().await?;
            check_status(reply).await?;
            Ok(())
        }
        #[cfg(feature = "websocket")]
        Address::Reply(message) => {
            let (kind, id) = message.feedback_address()?;
            client.store().send(kind, Some(id), Some(message), body)?;
            Ok(())
        }
        #[cfg(feature = "websocket")]
        Address::Action { kind, id } => {
            client.store().send(kind, Some(id), None, body)?;
            Ok(())
        }
    }
}
