// Copyright 2021, Collabora Ltd.
// SPDX-License-Identifier: MIT OR Apache-2.0

// Cancelled operation

use serde::Deserialize;

use crate::ddi::client::{check_status, Error};
use crate::ddi::common::{send_feedback, Address, Execution, Finished};
use crate::ddi::feedback::Feedback;
use crate::ddi::transport::{decode, Transport};
#[cfg(feature = "websocket")]
use crate::ddi::websocket::ServerMessage;

/// A request from the server to cancel an update.
///
/// Call [`CancelAction::fetch()`] to retrieve the details of the request,
/// such as the ID of the action to cancel.
///
/// Cancel actions need to be closed by sending feedback to the server using
/// [`CancelAction::send_cancel_success`] or [`CancelAction::send_cancel_failure`], or be
/// rejected using [`CancelAction::send_cancel_rejected`] if they cannot be cancelled anymore.
/// Use [`CancelAction::send_feedback`] to send a custom result.
#[derive(Debug)]
pub struct CancelAction {
    client: Transport,
    inner: Inner,
}

#[derive(Debug)]
enum Inner {
    Rest {
        url: String,
    },
    #[cfg(feature = "websocket")]
    Ws {
        message: ServerMessage,
    },
}

impl CancelAction {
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

    /// Retrieve the details of this cancel action from the server.
    pub async fn fetch(&self) -> Result<CancelInfo, Error> {
        match &self.inner {
            Inner::Rest { url } => {
                let reply = self.client.get(url).send().await?;
                let reply = check_status(reply).await?;

                decode::<CancelInfo>(reply).await
            }
            #[cfg(feature = "websocket")]
            Inner::Ws { message } => Ok(message.parse::<CancelInfo>()?),
        }
    }

    /// Report that the action was cancelled successfully, closing the cancel action.
    ///
    /// # Arguments
    /// * `code`: optional individual status code.
    /// * `details`: list of details message information.
    pub async fn send_cancel_success(
        &self,
        code: Option<i32>,
        details: Vec<&str>,
    ) -> Result<(), Error> {
        self.send_feedback(Execution::Closed, Finished::Success, code, details)
            .await
    }

    /// Report that cancelling the action failed, closing the cancel action.
    ///
    /// # Arguments
    /// * `code`: optional individual status code.
    /// * `details`: list of details message information.
    pub async fn send_cancel_failure(
        &self,
        code: Option<i32>,
        details: Vec<&str>,
    ) -> Result<(), Error> {
        self.send_feedback(Execution::Closed, Finished::Failure, code, details)
            .await
    }

    /// Reject the cancellation, e.g. because the action cannot be cancelled anymore.
    ///
    /// # Arguments
    /// * `code`: optional individual status code.
    /// * `details`: list of details message information.
    pub async fn send_cancel_rejected(
        &self,
        code: Option<i32>,
        details: Vec<&str>,
    ) -> Result<(), Error> {
        self.send_feedback(Execution::Rejected, Finished::None, code, details)
            .await
    }

    /// Send feedback to server about this cancel action.
    ///
    /// Use this to send a custom result, otherwise prefer [`CancelAction::send_cancel_success`],
    /// [`CancelAction::send_cancel_failure`] and [`CancelAction::send_cancel_rejected`].
    /// # Arguments
    /// * `execution`: status of the action execution.
    /// * `finished`: defined status of the result. The action will be kept open on the server until the controller on the device reports either [`Finished::Success`] or [`Finished::Failure`], or rejects the cancellation with [`Execution::Rejected`].
    /// * `code`: optional individual status code.
    /// * `details`: list of details message information.
    pub async fn send_feedback(
        &self,
        execution: Execution,
        finished: Finished,
        code: Option<i32>,
        details: Vec<&str>,
    ) -> Result<(), Error> {
        let details = details.iter().map(|m| m.to_string()).collect();
        let feedback = Feedback::new(execution, finished, None, code, details);

        match &self.inner {
            Inner::Rest { url } => send_feedback(&self.client, Address::Url(url), &feedback).await,
            #[cfg(feature = "websocket")]
            Inner::Ws { message } => {
                send_feedback(&self.client, Address::Reply(message), &feedback).await?;
                if feedback.is_terminal() {
                    // the server should acknowledge the end of an action right away
                    self.client.store().ping();
                }
                Ok(())
            }
        }
    }
}

/// The details of a cancel action.
#[derive(Debug, Deserialize)]
pub struct CancelInfo {
    id: Option<String>,
    #[serde(rename = "cancelAction")]
    cancel_action: CancelActionReply,
}

impl CancelInfo {
    /// The id of the cancel action itself, if provided by the server.
    pub fn action_id(&self) -> Option<&str> {
        self.id.as_deref()
    }

    /// The id of the action that needs to be canceled.
    pub fn stop_id(&self) -> &str {
        &self.cancel_action.stop_id
    }
}

#[derive(Debug, Deserialize)]
struct CancelActionReply {
    #[serde(rename = "stopId")]
    stop_id: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancel_info() {
        let info: CancelInfo =
            serde_json::from_str(r#"{"id": "11", "cancelAction": {"stopId": "12"}}"#).unwrap();
        assert_eq!(info.action_id(), Some("11"));
        assert_eq!(info.stop_id(), "12");

        // the id of the cancel action is optional
        let info: CancelInfo =
            serde_json::from_str(r#"{"cancelAction": {"stopId": "12"}}"#).unwrap();
        assert_eq!(info.action_id(), None);
        assert_eq!(info.stop_id(), "12");
    }
}
