// Copyright 2020, Collabora Ltd.
// SPDX-License-Identifier: MIT OR Apache-2.0

// Structures used to poll the status

use std::time::Duration;

use serde::Deserialize;

use crate::ddi::cancel_action::CancelAction;
use crate::ddi::client::Error;
use crate::ddi::common::LinkRepr;
use crate::ddi::config_data::ConfigRequest;
use crate::ddi::confirmation_base::ConfirmationRequest;
use crate::ddi::deployment_base::UpdatePreFetch;
use crate::ddi::transport::Transport;

#[derive(Debug, Deserialize)]
pub(crate) struct ReplyInternal {
    config: Option<Config>,
    // `links` is how hawkBit names the links of CBOR replies, see `LinkRepr`
    #[serde(rename = "_links", alias = "links")]
    links: Option<LinkRepr>,
}
#[derive(Debug, Deserialize)]
pub struct Config {
    polling: Option<Polling>,
}
#[derive(Debug, Deserialize)]
pub struct Polling {
    sleep: Option<String>,
}

/// Polling reply from the server
#[derive(Debug)]
pub struct Reply {
    reply: ReplyInternal,
    client: Transport,
}

impl Reply {
    pub(crate) fn new(reply: ReplyInternal, client: Transport) -> Self {
        Self { reply, client }
    }

    fn link(&self, name: &str) -> Option<String> {
        self.reply.links.as_ref()?.href(name).map(String::from)
    }

    /// Suggested sleeping time between two polling requests to the server, if the server provided one.
    pub fn polling_sleep(&self) -> Result<Option<Duration>, Error> {
        match self.reply.config.as_ref().and_then(|c| c.polling.as_ref()) {
            Some(polling) => polling.as_duration(),
            None => Ok(None),
        }
    }

    /// Returns pending configuration data request from the server, if any.
    pub fn config_data_request(&self) -> Option<ConfigRequest> {
        self.link("configData")
            .map(|l| ConfigRequest::new(self.client.clone(), l))
    }

    /// Returns pending update to deploy, if any.
    pub fn update(&self) -> Option<UpdatePreFetch> {
        self.link("deploymentBase")
            .map(|l| UpdatePreFetch::new(self.client.clone(), l))
    }

    /// Returns pending confirmations, if any.
    pub fn confirmation_base(&self) -> Option<ConfirmationRequest> {
        self.link("confirmationBase")
            .map(|l| ConfirmationRequest::new(self.client.clone(), l))
    }

    /// URL of the WebSocket stream advertised by the server, if any.
    #[cfg(feature = "websocket")]
    pub(crate) fn stream_url(&self) -> Option<String> {
        self.link("stream")
    }

    /// Returns pending cancel action, if any.
    pub fn cancel_action(&self) -> Option<CancelAction> {
        self.link("cancelAction")
            .map(|l| CancelAction::new(self.client.clone(), l))
    }
}

impl Polling {
    fn as_duration(&self) -> Result<Option<Duration>, Error> {
        let sleep = match &self.sleep {
            Some(sleep) => sleep,
            None => return Ok(None),
        };

        let parts: Vec<&str> = sleep.split(':').collect();
        let [h, m, s] = parts[..] else {
            return Err(Error::InvalidSleep);
        };

        // `u64::from_str` would also accept a leading '+'
        let parse = |p: &str| -> Result<u64, Error> {
            if p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) {
                return Err(Error::InvalidSleep);
            }
            p.parse().map_err(|_| Error::InvalidSleep)
        };

        let (h, m, s) = (parse(h)?, parse(m)?, parse(s)?);
        if m > 59 || s > 59 {
            return Err(Error::InvalidSleep);
        }
        let secs = h
            .checked_mul(3600)
            .and_then(|v| v.checked_add(m.checked_mul(60)?))
            .and_then(|v| v.checked_add(s))
            .ok_or(Error::InvalidSleep)?;

        Ok(Some(Duration::new(secs, 0)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn polling(sleep: &str) -> Polling {
        Polling {
            sleep: Some(sleep.to_string()),
        }
    }

    #[test]
    fn sleep_duration() {
        assert_eq!(
            polling("00:00:05").as_duration().unwrap(),
            Some(Duration::new(5, 0))
        );
        assert_eq!(
            polling("00:05:05").as_duration().unwrap(),
            Some(Duration::new(305, 0))
        );
        assert_eq!(
            polling("01:05:05").as_duration().unwrap(),
            Some(Duration::new(3905, 0))
        );
        assert!(polling("05:05").as_duration().is_err());
        assert!(polling("invalid").as_duration().is_err());
        for malformed in [
            "aa:bb:cc",
            "00:xx:05",
            "00:00:",
            "::",
            "+1:00:00",
            "00:00:-5",
            "00:00:05:00",
        ] {
            assert!(polling(malformed).as_duration().is_err(), "{}", malformed);
        }
        assert!(polling("99999999999999999999:00:00").as_duration().is_err());
        assert!(polling("18446744073709551615:00:00").as_duration().is_err());
        assert_eq!(Polling { sleep: None }.as_duration().unwrap(), None);
    }

    #[test]
    fn sleep_minutes_and_seconds_out_of_range() {
        assert_eq!(
            polling("100:59:59").as_duration().unwrap(),
            Some(Duration::new(100 * 3600 + 59 * 60 + 59, 0))
        );
        for invalid in ["00:60:00", "00:00:60", "00:99:00", "00:00:99", "01:60:60"] {
            assert!(polling(invalid).as_duration().is_err(), "{}", invalid);
        }
    }

    #[test]
    fn links_without_href_are_ignored() {
        let body = r#"{"_links": {
            "configData": {},
            "deploymentBase": {"title": "no href"},
            "confirmationBase": {"href": null},
            "cancelAction": {"href": "http://h/cancelAction/1"}
        }}"#;
        let internal: ReplyInternal = serde_json::from_str(body).unwrap();
        let reply = Reply::new(internal, Transport::default());
        assert!(reply.config_data_request().is_none());
        assert!(reply.update().is_none());
        assert!(reply.confirmation_base().is_none());
        // a link with href is still returned
        assert!(reply.cancel_action().is_some());
    }

    #[test]
    fn links_as_list() {
        // hawkBit encodes the links of CBOR documents as a list
        let body = r#"{"links": [
            {"rel": "configData", "href": "http://h/configData"},
            {"rel": "deploymentBase"},
            {"href": "http://h/no-rel"},
            {"rel": "cancelAction", "href": "http://h/cancelAction/1"}
        ]}"#;
        let internal: ReplyInternal = serde_json::from_str(body).unwrap();
        let reply = Reply::new(internal, Transport::default());
        assert!(reply.config_data_request().is_some());
        assert!(reply.cancel_action().is_some());
        // no href
        assert!(reply.update().is_none());
        assert!(reply.confirmation_base().is_none());
    }

    #[test]
    fn missing_fields_are_ignored() {
        for body in [
            "{}",
            r#"{"config": {}}"#,
            r#"{"config": {"polling": {}}}"#,
            r#"{"_links": {}}"#,
            r#"{"_links": {"deploymentBase": {}}}"#,
        ] {
            let internal: ReplyInternal = serde_json::from_str(body).unwrap();
            let reply = Reply::new(internal, Transport::default());
            assert_eq!(reply.polling_sleep().unwrap(), None);
            assert!(reply.config_data_request().is_none());
            assert!(reply.update().is_none());
            assert!(reply.confirmation_base().is_none());
            assert!(reply.cancel_action().is_none());
        }
    }
}
