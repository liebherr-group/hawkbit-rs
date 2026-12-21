// Copyright 2025, Liebherr Digital Development Center GmbH.
// SPDX-License-Identifier: MIT OR Apache-2.0

use serde::{Deserialize, Serialize};

use crate::ddi::client::{check_status, Error};
use crate::ddi::common::{send_feedback, Address};
use crate::ddi::deployment_base::{ActionHistory, Chunk, Deployment, MaintenanceWindow, Type};
use crate::ddi::transport::{decode, Transport};
#[cfg(feature = "websocket")]
use crate::ddi::websocket::ServerMessage;

#[derive(Debug, Clone)]
/// A pending confirmation whose details have not been retrieved yet.
///
/// Call [`ConfirmationRequest::update_info()`] to retrieve the details from server.
pub struct ConfirmationRequest {
    client: Transport,
    inner: Inner,
}

#[derive(Debug, Clone)]
enum Inner {
    Rest {
        url: String,
    },
    #[cfg(feature = "websocket")]
    Ws {
        message: ServerMessage,
    },
}

impl ConfirmationRequest {
    pub(crate) fn new(client: Transport, url: String) -> Self {
        Self {
            client,
            inner: Inner::Rest { url },
        }
    }

    #[cfg(feature = "websocket")]
    pub(crate) fn from_message(client: Transport, message: ServerMessage) -> Self {
        Self {
            client,
            inner: Inner::Ws { message },
        }
    }

    /// Confirm the confirmation request. The server should then proceed with the update and make a deploymentBase available.
    ///
    /// # Arguments
    /// * `code`: optional individual status code.
    /// * `details`: list of details message information.
    pub async fn confirm(&self, code: Option<i32>, details: Vec<&str>) -> Result<(), Error> {
        self.send_feedback(ConfirmationResponse::Confirmed, code, details)
            .await
    }

    /// Decline the confirmation request. This will not change the status on the server and the same confirmation request will be received on the next poll.
    ///
    /// # Arguments
    /// * `code`: optional individual status code.
    /// * `details`: list of details message information.
    pub async fn decline(&self, code: Option<i32>, details: Vec<&str>) -> Result<(), Error> {
        self.send_feedback(ConfirmationResponse::Denied, code, details)
            .await
    }

    async fn send_feedback(
        &self,
        response: ConfirmationResponse,
        code: Option<i32>,
        details: Vec<&str>,
    ) -> Result<(), Error> {
        let details = details.iter().map(|m| m.to_string()).collect();
        let confirmation = Confirmation::new(response, code, details);

        let address = match &self.inner {
            Inner::Rest { url } => Address::Url(url),
            #[cfg(feature = "websocket")]
            Inner::Ws { message } => Address::Reply(message),
        };

        send_feedback(&self.client, address, &confirmation).await
    }

    /// Fetch the details of the update to be confirmed
    pub async fn update_info(&self) -> Result<ConfirmationInfo, Error> {
        let reply = match &self.inner {
            Inner::Rest { url } => {
                let reply = self.client.get(url).send().await?;
                let reply = check_status(reply).await?;

                decode(reply).await?
            }
            #[cfg(feature = "websocket")]
            Inner::Ws { message } => message.parse()?,
        };

        Ok(ConfirmationInfo {
            reply,
            client: self.client.clone(),
        })
    }

    /// The metadata of all chunks of the update.
    pub async fn metadata(&self) -> Result<Vec<(String, String)>, Error> {
        let client = self.client.clone();

        // get update information from the server
        let update = self.update_info().await?.reply;

        // get all chunks of the update
        let chunks: Vec<Chunk> = update
            .confirmation
            .chunks
            .iter()
            .map(move |c| Chunk::new(c, client.clone()))
            .collect();

        // collect all metadata of each chunk
        let metadata = chunks
            .iter()
            .flat_map(|c| c.metadata().collect::<Vec<(&str, &str)>>())
            .map(|(k, v): (&str, &str)| (k.to_string(), v.to_string()))
            .collect();

        Ok(metadata)
    }
}

/// The downloaded details of a confirmation request.
#[derive(Debug)]
pub struct ConfirmationInfo {
    client: Transport,
    reply: Reply,
}

impl ConfirmationInfo {
    /// Get all metadata of all chunks of the update.
    pub fn metadata(&self) -> Vec<(String, String)> {
        // get all chunks of the update
        let chunks: Vec<Chunk> = self
            .reply
            .confirmation
            .chunks
            .iter()
            .map(move |c| Chunk::new(c, self.client.clone()))
            .collect();

        // collect all metadata of each chunk
        let metadata = chunks
            .iter()
            .flat_map(|c| c.metadata().collect::<Vec<(&str, &str)>>())
            .map(|(k, v): (&str, &str)| (k.to_string(), v.to_string()))
            .collect();

        metadata
    }

    /// Get the action ID of the update to be confirmed.
    pub fn action_id(&self) -> &str {
        &self.reply.id
    }

    /// Handling for the download part of the provisioning process, if specified by the server.
    pub fn download_type(&self) -> Option<Type> {
        self.reply.confirmation.download
    }

    /// Handling for the update part of the provisioning process, if specified by the server.
    pub fn update_type(&self) -> Option<Type> {
        self.reply.confirmation.update
    }

    /// If set, the update is part of a maintenance window.
    pub fn maintenance_window(&self) -> Option<MaintenanceWindow> {
        self.reply.confirmation.maintenance_window
    }

    /// An iterator on all the software chunks of the update.
    pub fn chunks(&self) -> impl Iterator<Item = Chunk<'_>> {
        let client = self.client.clone();

        self.reply
            .confirmation
            .chunks
            .iter()
            .map(move |c| Chunk::new(c, client.clone()))
    }

    /// The deployment history reported by the server, if any.
    pub fn action_history(&self) -> Option<&ActionHistory> {
        self.reply.action_history.as_ref()
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct Reply {
    id: String,
    confirmation: Deployment,
    #[serde(rename = "actionHistory")]
    action_history: Option<ActionHistory>,
}

/// The response to a confirmation request.
#[derive(Debug, Deserialize, Serialize, Copy, Clone, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum ConfirmationResponse {
    /// Proceed with the download
    Confirmed,
    /// Decline the confirmation and do not update
    Denied,
}

#[derive(Debug, Serialize)]
pub struct Confirmation {
    confirmation: ConfirmationResponse,
    #[serde(skip_serializing_if = "Option::is_none")]
    code: Option<i32>,
    details: Vec<String>,
}

impl Confirmation {
    pub fn new(
        confirmation: ConfirmationResponse,
        code: Option<i32>,
        details: Vec<String>,
    ) -> Self {
        Self {
            confirmation,
            code,
            details,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(body: &str) -> ConfirmationInfo {
        ConfirmationInfo {
            client: Transport::default(),
            reply: serde_json::from_str(body).unwrap(),
        }
    }

    #[test]
    fn minimal_reply() {
        let info = info(r#"{"id": "6", "confirmation": {"chunks": []}}"#);
        assert_eq!(info.action_id(), "6");
        assert_eq!(info.download_type(), None);
        assert_eq!(info.update_type(), None);
        assert_eq!(info.maintenance_window(), None);
        assert_eq!(info.chunks().count(), 0);
        assert!(info.action_history().is_none());
    }

    #[test]
    fn full_reply() {
        let info = info(
            r#"{
                "id": "6",
                "confirmation": {
                    "download": "forced",
                    "update": "attempt",
                    "maintenanceWindow": "available",
                    "chunks": [{
                        "part": "os", "name": "n", "version": "1",
                        "artifacts": [{"filename": "f", "_links": {
                            "download": {"href": "https://h/f"},
                            "md5sum": {"href": "https://h/f.MD5SUM"}
                        }}]
                    }]
                },
                "actionHistory": {"status": "WAIT_FOR_CONFIRMATION", "messages": ["a", "b"]},
                "_links": {"confirmationBase": {"href": "http://h/6"}}
            }"#,
        );
        assert_eq!(info.download_type(), Some(Type::Forced));
        assert_eq!(info.update_type(), Some(Type::Attempt));
        assert_eq!(
            info.maintenance_window(),
            Some(MaintenanceWindow::Available)
        );
        assert_eq!(info.chunks().count(), 1);

        // the artifacts are usable (e.g. to download them) before confirming
        let chunk = info.chunks().next().unwrap();
        let artifact = chunk.artifacts().next().unwrap();
        assert_eq!(artifact.filename(), "f");

        let history = info.action_history().unwrap();
        assert_eq!(history.status(), Some("WAIT_FOR_CONFIRMATION"));
        assert_eq!(history.messages(), ["a", "b"]);
    }

    #[test]
    fn empty_action_history() {
        let info = info(r#"{"id": "6", "confirmation": {"chunks": []}, "actionHistory": {}}"#);
        let history = info.action_history().unwrap();
        assert_eq!(history.status(), None);
        assert!(history.messages().is_empty());
    }
}
