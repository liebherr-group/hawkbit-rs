// Copyright 2020, Collabora Ltd.
// SPDX-License-Identifier: MIT OR Apache-2.0

// Structures used to send config data

use std::collections::HashMap;

use reqwest::Client;
use serde::Serialize;

use crate::ddi::client::check_status;
use crate::ddi::Error;

/// A request from the server asking to upload the device configuration.
#[derive(Debug)]
pub struct ConfigRequest {
    client: Client,
    url: String,
}

impl ConfigRequest {
    pub(crate) fn new(client: Client, url: String) -> Self {
        Self { client, url }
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
        let reply = self.client.put(&self.url).json(&data).send().await?;

        check_status(reply).await?;
        Ok(())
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
