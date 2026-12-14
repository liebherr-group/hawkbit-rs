// Copyright 2020-2021, Collabora Ltd.
// SPDX-License-Identifier: MIT OR Apache-2.0

//! [Direct Device Integration](https://www.eclipse.org/hawkbit/apis/ddi_api/) API
//!
//! This module provides API for devices to poll their hawkBit server, upload their configuration
//! and download updates.
//!
//! Devices would typically create a [`Client`] using [`Client::new`]
//! and would then regularly call [`Client::poll`] checking for updates.
//!
//! See `examples/polling.rs` demonstrating how to use it.

mod cancel_action;
mod client;
mod common;
mod config_data;
mod confirmation_base;
mod deployment_base;
mod feedback;
mod poll;
mod transport;
#[cfg(feature = "websocket")]
mod websocket;

pub use cancel_action::{CancelAction, CancelInfo};
pub use client::{Client, ClientAuthorization, ClientBuilder, Error, ExceptionInfo, ServerError};
pub use common::{Execution, Finished, Progress};
pub use config_data::{ConfigRequest, Mode};
pub use confirmation_base::{ConfirmationInfo, ConfirmationRequest, ConfirmationResponse};
#[cfg(feature = "hash-digest")]
pub use deployment_base::ChecksumType;
pub use deployment_base::{
    ActionHistory, Artifact, Chunk, DownloadedArtifact, MaintenanceWindow, Type, Update,
    UpdatePreFetch,
};
pub use poll::Reply;
pub use transport::ContentType;
#[cfg(feature = "websocket")]
pub use websocket::{ServerEvent, WebsocketError};
