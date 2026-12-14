// Copyright 2020, Collabora Ltd.
// SPDX-License-Identifier: MIT OR Apache-2.0

// Structures used to send config data

use std::collections::HashMap;

use serde::Serialize;

use crate::ddi::client::check_status;
use crate::ddi::transport::Transport;
#[cfg(feature = "websocket")]
use crate::ddi::websocket::{MessageType, ServerMessage};
use crate::ddi::Error;

/// A request from the server asking to upload the device configuration.
#[derive(Debug)]
pub struct ConfigRequest {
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

impl ConfigRequest {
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

    /// Send the requested device configuration to the server.
    ///
    /// The configuration is a map of attribute names to values and must contain at least one entry,
    /// otherwise [`Error::EmptyConfigData`] is returned.
    pub async fn upload(
        &self,
        mode: Option<Mode>,
        data: HashMap<String, String>,
    ) -> Result<(), Error> {
        if data.is_empty() {
            return Err(Error::EmptyConfigData);
        }

        let data = ConfigData { mode, data };

        match &self.inner {
            Inner::Rest { url } => {
                let reply = self.client.put(url, &data)?.send().await?;

                check_status(reply).await?;
                Ok(())
            }
            #[cfg(feature = "websocket")]
            Inner::Ws { message } => {
                self.client
                    .store()
                    .send(MessageType::ConfigData, None, Some(message), &data)?;
                Ok(())
            }
        }
    }
}

#[derive(Debug, Serialize)]
struct ConfigData {
    #[serde(skip_serializing_if = "Option::is_none")]
    mode: Option<Mode>,
    data: HashMap<String, String>,
}

/// Update mode that should be applied when updating target
// FIXME: would be good to have better documentation of the fields but the spec does not say much
#[derive(Debug, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// Merge
    Merge,
    /// Replace
    Replace,
    /// Remove
    Remove,
}
