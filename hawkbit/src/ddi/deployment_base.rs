// Copyright 2020, Collabora Ltd.
// SPDX-License-Identifier: MIT OR Apache-2.0

// Structures when querying deployment

#[cfg(feature = "hash-sha256")]
use std::convert::TryFrom;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use futures::{prelude::*, TryStreamExt};
use reqwest::header::RANGE;
use reqwest::Response;
use serde::de::Deserializer;
use serde::{Deserialize, Serialize};

use tokio::fs::OpenOptions;
use tokio::{
    fs::{DirBuilder, File},
    io::AsyncWriteExt,
};

use crate::ddi::client::{check_status, Error};
use crate::ddi::common::{send_feedback, Address, Execution, Finished, LinkRepr, Progress};
use crate::ddi::feedback::Feedback;
use crate::ddi::transport::{decode, Transport};
#[cfg(feature = "websocket")]
use crate::ddi::websocket::{MessageType, ServerMessage};

/// Get the file size from metadata in a platform independent way
fn file_size(metadata: &std::fs::Metadata) -> u64 {
    #[cfg(target_family = "unix")]
    {
        use std::os::unix::fs::MetadataExt;
        metadata.size()
    }
    #[cfg(target_family = "windows")]
    {
        use std::os::windows::fs::MetadataExt;
        metadata.file_size()
    }
}

#[derive(Debug, Clone)]
/// A pending update whose details have not been retrieved yet.
///
/// Call [`UpdatePreFetch::fetch()`] to retrieve the details from server.
pub struct UpdatePreFetch {
    client: Transport,
    inner: PreFetchInner,
}

#[derive(Debug, Clone)]
enum PreFetchInner {
    Rest {
        url: String,
    },
    #[cfg(feature = "websocket")]
    Ws {
        message: ServerMessage,
    },
}

impl UpdatePreFetch {
    pub(crate) fn new(client: Transport, url: String) -> Self {
        Self {
            client,
            inner: PreFetchInner::Rest { url },
        }
    }

    #[cfg(feature = "websocket")]
    pub(crate) fn from_message(client: Transport, message: ServerMessage) -> Self {
        Self {
            client,
            inner: PreFetchInner::Ws { message },
        }
    }

    /// Retrieve details about the update.
    pub async fn fetch(self) -> Result<Update, Error> {
        match self.inner {
            PreFetchInner::Rest { url } => {
                let reply = self.client.get(&url).send().await?;
                let reply = check_status(reply).await?;

                let reply = decode::<Reply>(reply).await?;
                Ok(Update::new(self.client, reply, url))
            }
            #[cfg(feature = "websocket")]
            PreFetchInner::Ws { message } => {
                // the server already pushed the details
                let reply = message.parse::<Reply>()?;
                Ok(Update {
                    client: self.client,
                    info: reply,
                    inner: UpdateInner::Ws,
                })
            }
        }
    }
}

#[derive(Debug, Deserialize)]
struct Reply {
    id: String,
    deployment: Deployment,
    #[serde(rename = "actionHistory")]
    action_history: Option<ActionHistory>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Deployment {
    pub(crate) download: Option<Type>,
    pub(crate) update: Option<Type>,
    #[serde(rename = "maintenanceWindow")]
    pub(crate) maintenance_window: Option<MaintenanceWindow>,
    pub(crate) chunks: Vec<ChunkInternal>,
}

/// How the download or update should be processed by the target.
#[derive(Debug, Deserialize, Serialize, Copy, Clone, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Type {
    /// Do not process yet
    Skip,
    /// Server asks to process
    Attempt,
    /// Server requests immediate processing
    Forced,
}

/// Separation of download and installation by defining a maintenance window for the installation.
#[derive(Debug, Deserialize, Serialize, Copy, Clone, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum MaintenanceWindow {
    /// Maintenance window is available
    Available,
    /// Maintenance window is unavailable
    Unavailable,
}

#[derive(Debug, Deserialize)]
pub(crate) struct ChunkInternal {
    #[serde(default)]
    metadata: Vec<Metadata>,
    part: String,
    name: String,
    version: String,
    #[serde(default)]
    artifacts: Vec<ArtifactInternal>,
    encrypted: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct Metadata {
    key: String,
    value: String,
}

#[derive(Debug, Deserialize)]
struct ArtifactInternal {
    filename: String,
    #[serde(default)]
    hashes: Hashes,
    // The spec uses int64 instead of uint64, negative sizes are handed to the user as is.
    size: Option<i64>,
    // `links` is how hawkBit names the links of CBOR replies, see `LinkRepr`
    #[serde(rename = "_links", alias = "links", default)]
    links: Links,
}

#[derive(Debug, Deserialize, Clone, Default)]
#[allow(dead_code)]
struct Hashes {
    #[serde(default, deserialize_with = "lowercase")]
    sha1: Option<String>,
    #[serde(default, deserialize_with = "lowercase")]
    md5: Option<String>,
    #[serde(default, deserialize_with = "lowercase")]
    sha256: Option<String>,
}

/// The checksums are compared against lowercase hex digests.
fn lowercase<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    Ok(Option::<String>::deserialize(deserializer)?.map(|s| s.to_lowercase()))
}

impl From<LinkRepr> for Links {
    fn from(links: LinkRepr) -> Self {
        // links without href are unusable and treated as missing
        let download = |name: &str, md5sum: &str| {
            links.href(name).map(|content| Download {
                content: content.to_string(),
                md5sum: links.href(md5sum).map(String::from),
            })
        };

        Links {
            https: download("download", "md5sum"),
            http: download("download-http", "md5sum-http"),
        }
    }
}

#[derive(Debug)]
#[allow(dead_code)]
struct Download {
    content: String,
    md5sum: Option<String>,
}

/// Download links of a single artifact, both are `None` if the server provided no usable link.
#[derive(Debug, Default, Deserialize)]
#[serde(from = "LinkRepr")]
struct Links {
    http: Option<Download>,
    https: Option<Download>,
}

/// Current deployment state, based on the feedback previously sent by the device.
#[derive(Debug, Deserialize)]
pub struct ActionHistory {
    status: Option<String>,
    #[serde(default)]
    messages: Vec<String>,
}

impl ActionHistory {
    /// Status of the deployment, such as `RUNNING`.
    pub fn status(&self) -> Option<&str> {
        self.status.as_deref()
    }

    /// Messages previously sent to the feedback channel, in LIFO order.
    ///
    /// The first message is set by the system and describes the trigger of the deployment.
    pub fn messages(&self) -> &[String] {
        &self.messages
    }
}

/// A pending update to deploy.
#[derive(Debug)]
pub struct Update {
    client: Transport,
    info: Reply,
    inner: UpdateInner,
}

#[derive(Debug)]
enum UpdateInner {
    Rest {
        url: String,
    },
    #[cfg(feature = "websocket")]
    Ws,
}

impl Update {
    fn new(client: Transport, info: Reply, url: String) -> Self {
        Self {
            client,
            info,
            inner: UpdateInner::Rest { url },
        }
    }

    /// The action id of the current update.
    pub fn action_id(&self) -> &str {
        &self.info.id
    }

    /// Handling for the download part of the provisioning process, if specified by the server.
    pub fn download_type(&self) -> Option<Type> {
        self.info.deployment.download
    }

    /// Handling for the update part of the provisioning process, if specified by the server.
    pub fn update_type(&self) -> Option<Type> {
        self.info.deployment.update
    }

    /// If set, the update is part of a maintenance window.
    pub fn maintenance_window(&self) -> Option<MaintenanceWindow> {
        self.info.deployment.maintenance_window
    }

    /// The deployment history reported by the server, if any.
    pub fn action_history(&self) -> Option<&ActionHistory> {
        self.info.action_history.as_ref()
    }

    /// An iterator on all the software chunks of the update.
    pub fn chunks(&self) -> impl Iterator<Item = Chunk<'_>> {
        let client = self.client.clone();

        self.info
            .deployment
            .chunks
            .iter()
            .map(move |c| Chunk::new(c, client.clone()))
    }

    /// Download all software chunks to the directory defined in `dir`.
    pub async fn download(&self, dir: &Path) -> Result<Vec<DownloadedArtifact>, Error> {
        let mut result = Vec::new();
        for c in self.chunks() {
            let downloaded = c.download(dir).await?;
            result.extend(downloaded);
        }

        Ok(result)
    }

    /// Send feedback to server about this update, with custom progress information.
    ///
    /// # Arguments
    /// * `execution`: status of the action execution.
    /// * `finished`: defined status of the result. The action will be kept open on the server until the controller on the device reports either [`Finished::Success`] or [`Finished::Failure`].
    /// * `progress`: progress assumption of the device.
    /// * `code`: optional individual status code.
    /// * `details`: list of details message information.
    pub async fn send_feedback_with_progress(
        &self,
        execution: Execution,
        finished: Finished,
        progress: Progress,
        code: Option<i32>,
        details: Vec<&str>,
    ) -> Result<(), Error> {
        self.send(execution, finished, Some(progress), code, details)
            .await
    }

    /// Send feedback to server about this update.
    ///
    /// Same as [`Update::send_feedback_with_progress`] but without passing custom progress information about the update.
    pub async fn send_feedback(
        &self,
        execution: Execution,
        finished: Finished,
        code: Option<i32>,
        details: Vec<&str>,
    ) -> Result<(), Error> {
        self.send(execution, finished, None, code, details).await
    }

    /// Upload a file, such as an installer log, to the action (DDI feedback upload extension).
    ///
    /// A repeated upload with the same `file_name` replaces the earlier one. Uploads are
    /// diagnostic data: a failure should not fail the update. The files are best sent before
    /// the terminal feedback.
    ///
    /// For an update received over the stream, the file goes over the stream: in as many messages
    /// as the maximum size announced by the server requires, buffered and resent like feedback.
    /// The result of the server is not reported, and it fails with
    /// [`WebsocketError::UploadNotSupported`](crate::ddi::WebsocketError::UploadNotSupported)
    /// if the server did not announce support for uploads. For an update from polling it is an
    /// HTTP request, whose failure is reported.
    ///
    /// # Arguments
    /// * `file_name`: plain file name without path separators.
    /// * `content_type`: media type of the file, such as `text/plain`.
    /// * `data`: the whole content of the file.
    #[cfg(feature = "ddi-ext")]
    pub async fn upload_file(
        &self,
        file_name: &str,
        content_type: &str,
        data: impl Into<Bytes>,
    ) -> Result<(), Error> {
        if file_name.is_empty()
            || file_name
                .chars()
                .any(|c| c == '/' || c == '\\' || c.is_control())
        {
            return Err(Error::InvalidFileName);
        }
        let data: Bytes = data.into();

        match &self.inner {
            UpdateInner::Rest { url } => {
                let mut url: url::Url = url.parse()?;
                url.path_segments_mut()
                    .map_err(|_| url::ParseError::SetHostOnCannotBeABaseUrl)?
                    .push("feedback")
                    .push(file_name);
                url.set_query(None);

                let reply = self.client.upload(url, content_type, data).send().await?;
                check_status(reply).await?;
                Ok(())
            }
            UpdateInner::Ws => {
                self.client
                    .store()
                    .upload(&self.info.id, file_name, content_type, data)?;
                Ok(())
            }
        }
    }

    async fn send(
        &self,
        execution: Execution,
        finished: Finished,
        progress: Option<Progress>,
        code: Option<i32>,
        details: Vec<&str>,
    ) -> Result<(), Error> {
        let details = details.iter().map(|m| m.to_string()).collect();
        let feedback = Feedback::new(execution, finished, progress, code, details);

        match &self.inner {
            UpdateInner::Rest { url } => {
                send_feedback(&self.client, Address::Url(url), &feedback).await
            }
            #[cfg(feature = "websocket")]
            UpdateInner::Ws => {
                let address = Address::Action {
                    kind: MessageType::Feedback,
                    id: &self.info.id,
                };
                send_feedback(&self.client, address, &feedback).await?;
                if feedback.is_terminal() {
                    // the server should acknowledge the end of an action right away
                    self.client.store().ping();
                }
                Ok(())
            }
        }
    }
}

/// Software chunk of an update.
#[derive(Debug)]
pub struct Chunk<'a> {
    chunk: &'a ChunkInternal,
    client: Transport,
}

impl<'a> Chunk<'a> {
    pub(crate) fn new(chunk: &'a ChunkInternal, client: Transport) -> Self {
        Self { chunk, client }
    }

    /// Type of the chunk.
    pub fn part(&self) -> &str {
        &self.chunk.part
    }

    /// Name of the chunk.
    pub fn name(&self) -> &str {
        &self.chunk.name
    }

    /// Software version of the chunk.
    pub fn version(&self) -> &str {
        &self.chunk.version
    }

    /// Whether the chunk is encrypted, if specified by the server.
    pub fn encrypted(&self) -> Option<bool> {
        self.chunk.encrypted
    }

    /// An iterator on all the artifacts of the chunk.
    pub fn artifacts(&self) -> impl Iterator<Item = Artifact<'_>> {
        let client = self.client.clone();

        self.chunk
            .artifacts
            .iter()
            .map(move |a| Artifact::new(a, client.clone()))
    }

    /// An iterator on all the metadata of the chunk.
    pub fn metadata(&self) -> impl Iterator<Item = (&str, &str)> {
        self.chunk
            .metadata
            .iter()
            .map(|a| (a.key.as_str(), a.value.as_str()))
    }

    /// Download all artifacts of the chunk to the directory defined in `dir`.
    pub async fn download(&'a self, dir: &Path) -> Result<Vec<DownloadedArtifact>, Error> {
        let mut dir = dir.to_path_buf();
        dir.push(self.name());
        let mut result = Vec::new();

        for a in self.artifacts() {
            let downloaded = a.download(&dir).await?;
            result.push(downloaded);
        }

        Ok(result)
    }
}

/// A single file part of a [`Chunk`] to download.
#[derive(Debug)]
pub struct Artifact<'a> {
    artifact: &'a ArtifactInternal,
    client: Transport,
}

impl<'a> Artifact<'a> {
    fn new(artifact: &'a ArtifactInternal, client: Transport) -> Self {
        Self { artifact, client }
    }

    /// The name of the file.
    pub fn filename(&self) -> &str {
        &self.artifact.filename
    }

    /// The size of the file, if specified by the server.
    ///
    /// The spec uses a signed 64 bit integer, a negative value is returned as is.
    pub fn size(&self) -> Option<i64> {
        self.artifact.size
    }

    /// Returns the expected md5sum of the downloaded file, if provided by the server.
    #[cfg(feature = "hash-md5")]
    pub fn md5(&self) -> Option<String> {
        self.artifact.hashes.md5.clone()
    }

    /// Returns the expected sha1sum of the downloaded file, if provided by the server.
    #[cfg(feature = "hash-sha1")]
    pub fn sha1(&self) -> Option<String> {
        self.artifact.hashes.sha1.clone()
    }

    /// Returns the expected sha256sum of the downloaded file, if provided by the server.
    #[cfg(feature = "hash-sha256")]
    pub fn sha256(&self) -> Option<String> {
        self.artifact.hashes.sha256.clone()
    }

    fn download_link(&self) -> Result<&Download, Error> {
        self.artifact
            .links
            .https
            .as_ref()
            .or(self.artifact.links.http.as_ref())
            .ok_or(Error::MissingDownloadLink)
    }

    async fn download_response(&'a self) -> Result<Response, Error> {
        let download = self.download_link()?;

        let resp = self.client.download(&download.content).send().await?;

        check_status(resp).await
    }

    async fn download_response_range(&'a self, offset: u64) -> Result<Response, Error> {
        let download = self.download_link()?;

        let resp = self
            .client
            .download(&download.content)
            .header(RANGE, format!("bytes={offset}-"))
            .send()
            .await?;

        check_status(resp).await
    }

    /// Download the artifact file to the directory defined in `dir`.
    pub async fn download(&'a self, dir: &Path) -> Result<DownloadedArtifact, Error> {
        if !dir.exists() {
            DirBuilder::new().recursive(true).create(dir).await?;
        }

        // Check if the file is already there (e.g. downloaded in a previous try)
        // and seems to be the file we are expecting.
        // In this case we can use this file directly and skip the download.
        #[cfg(feature = "hash-sha256")]
        {
            let mut file_name = dir.to_path_buf();
            file_name.push(self.filename());
            if tokio::fs::try_exists(&file_name).await? {
                // lets check if the files size matches our expectation (if the server told us)
                let metadata = tokio::fs::metadata(&file_name).await?;
                let size_matches = match self.artifact.size {
                    Some(size) => u64::try_from(size).ok() == Some(file_size(&metadata)),
                    None => true,
                };
                if size_matches {
                    // lets check if the file hash matches our expectation
                    let artifact = DownloadedArtifact::new(file_name, self.artifact.hashes.clone());
                    if artifact.check_sha256().await.is_ok() {
                        // filename, size and hash are as expected.
                        // so we we can assume that the existant file, is the file given in the deployment
                        // so we can skip the download and use the file from cache
                        return Ok(artifact);
                    }
                }
            }
        }

        // the file is first downloaded to a .part file in order to
        // be able to resume the download in case of a disconnection.
        // If a part file already exists, we try to resume the download (if supported by the server).
        let mut file_name_part = dir.to_path_buf();
        file_name_part.push(format!("{}.part", self.filename()));

        let mut resp = if tokio::fs::try_exists(&file_name_part).await? {
            // try to resume the download
            let metadata = tokio::fs::metadata(&file_name_part).await?;
            match self.download_response_range(file_size(&metadata)).await {
                // The part file does not fit the artifact anymore (e.g. it is already as large
                // as the artifact), start over. The part file is truncated below.
                Err(Error::Server(e))
                    if e.status() == reqwest::StatusCode::RANGE_NOT_SATISFIABLE =>
                {
                    self.download_response().await?
                }
                resp => resp?,
            }
        } else {
            self.download_response().await?
        };

        let mut dest = if resp.status() == reqwest::StatusCode::PARTIAL_CONTENT {
            // the server supports range requests, we can resume the download
            OpenOptions::new()
                .append(true)
                .open(&file_name_part)
                .await?
        } else {
            File::create(&file_name_part).await?
        };

        while let Some(chunk) = resp.chunk().await? {
            dest.write_all(&chunk).await?;
        }

        let mut file_name = dir.to_path_buf();
        file_name.push(self.filename());

        // rename the file to remove the .part extension after the download is complete
        tokio::fs::rename(&file_name_part, &file_name).await?;

        Ok(DownloadedArtifact::new(
            file_name,
            self.artifact.hashes.clone(),
        ))
    }

    /// Provide a `Stream` of `Bytes` to download the artifact.
    ///
    /// This can be used as an alternative to [`Artifact::download`],
    /// for example, to extract an archive while it's being downloaded,
    /// saving the need to store the archive file on disk.
    pub async fn download_stream(
        &'a self,
    ) -> Result<impl Stream<Item = Result<Bytes, Error>>, Error> {
        let resp = self.download_response().await?;

        Ok(resp.bytes_stream().map_err(|e| e.into()))
    }

    /// Provide a `Stream` of `Bytes` to download the artifact while checking md5 checksum.
    ///
    /// The stream will yield the same data as [`Artifact::download_stream`] but will raise
    /// an error if the md5sum of the downloaded data does not match the one provided by the server.
    #[cfg(feature = "hash-md5")]
    pub async fn download_stream_with_md5_check(
        &'a self,
    ) -> Result<impl Stream<Item = Result<Bytes, Error>>, Error> {
        let stream = self.download_stream().await?;
        let hasher = DownloadHasher::new_md5(self.artifact.hashes.md5.clone())?;

        let stream = DownloadStreamHash {
            stream: Box::new(stream),
            hasher,
        };

        Ok(stream)
    }

    /// Provide a `Stream` of `Bytes` to download the artifact while checking sha1 checksum.
    ///
    /// The stream will yield the same data as [`Artifact::download_stream`] but will raise
    /// an error if the sha1sum of the downloaded data does not match the one provided by the server.
    #[cfg(feature = "hash-sha1")]
    pub async fn download_stream_with_sha1_check(
        &'a self,
    ) -> Result<impl Stream<Item = Result<Bytes, Error>>, Error> {
        let stream = self.download_stream().await?;
        let hasher = DownloadHasher::new_sha1(self.artifact.hashes.sha1.clone())?;

        let stream = DownloadStreamHash {
            stream: Box::new(stream),
            hasher,
        };

        Ok(stream)
    }

    /// Provide a `Stream` of `Bytes` to download the artifact while checking sha256 checksum.
    ///
    /// The stream will yield the same data as [`Artifact::download_stream`] but will raise
    /// an error if the sha256sum of the downloaded data does not match the one provided by the server.
    #[cfg(feature = "hash-sha256")]
    pub async fn download_stream_with_sha256_check(
        &'a self,
    ) -> Result<impl Stream<Item = Result<Bytes, Error>>, Error> {
        let stream = self.download_stream().await?;
        let hasher = DownloadHasher::new_sha256(self.artifact.hashes.sha256.clone())?;

        let stream = DownloadStreamHash {
            stream: Box::new(stream),
            hasher,
        };

        Ok(stream)
    }
}

/// A downloaded file part of a [`Chunk`].
#[allow(dead_code)]
#[derive(Debug)]
pub struct DownloadedArtifact {
    file: PathBuf,
    hashes: Hashes,
}

cfg_if::cfg_if! {
    if #[cfg(feature = "hash-digest")] {
        use std::{
            pin::Pin,
            task::Poll,
        };
        use digest::Digest;

        const HASH_BUFFER_SIZE: usize = 4096;

        /// Enum representing the different type of supported checksums
        #[derive(Debug, strum::Display, Clone)]
        pub enum ChecksumType {
            /// md5
            #[cfg(feature = "hash-md5")]
            Md5,
            /// sha1
            #[cfg(feature = "hash-sha1")]
            Sha1,
            /// sha256
            #[cfg(feature = "hash-sha256")]
            Sha256,
        }

        // quite complex trait bounds because of requirements so LowerHex is implemented on the output
        #[derive(Clone)]
        struct DownloadHasher<T>
        where
            T: Digest,
            <T as digest::OutputSizeUser>::OutputSize: core::ops::Add,
            <<T as digest::OutputSizeUser>::OutputSize as core::ops::Add>::Output: digest::generic_array::ArrayLength<u8>
        {
            hasher: T,
            expected: String,
            error: ChecksumType,
        }

        impl<T> DownloadHasher<T>
        where
            T: Digest,
            <T as digest::OutputSizeUser>::OutputSize: core::ops::Add,
            <<T as digest::OutputSizeUser>::OutputSize as core::ops::Add>::Output: digest::generic_array::ArrayLength<u8>
        {
            fn update(&mut self, data: impl AsRef<[u8]>) {
                self.hasher.update(data);
            }

            fn finalize(self) -> Result<(), Error> {
                let digest = self.hasher.finalize();

                if format!("{:x}", digest) == self.expected {
                    Ok(())
                } else {
                    Err(Error::ChecksumError(self.error))
                }
            }
        }

        #[cfg(feature = "hash-md5")]
        impl DownloadHasher<md5::Md5> {
            fn new_md5(expected: Option<String>) -> Result<Self, Error> {
                Ok(Self {
                    hasher: md5::Md5::new(),
                    expected: expected.ok_or(Error::MissingChecksum(ChecksumType::Md5))?,
                    error: ChecksumType::Md5,
                })
            }
        }

        #[cfg(feature = "hash-sha1")]
        impl DownloadHasher<sha1::Sha1> {
            fn new_sha1(expected: Option<String>) -> Result<Self, Error> {
                Ok(Self {
                    hasher: sha1::Sha1::new(),
                    expected: expected.ok_or(Error::MissingChecksum(ChecksumType::Sha1))?,
                    error: ChecksumType::Sha1,
                })
            }
        }

        #[cfg(feature = "hash-sha256")]
        impl DownloadHasher<sha2::Sha256> {
            fn new_sha256(expected: Option<String>) -> Result<Self, Error> {
                Ok(Self {
                    hasher: sha2::Sha256::new(),
                    expected: expected.ok_or(Error::MissingChecksum(ChecksumType::Sha256))?,
                    error: ChecksumType::Sha256,
                })
            }
        }

        struct DownloadStreamHash<T>
        where
            T: Digest,
            <T as digest::OutputSizeUser>::OutputSize: core::ops::Add,
            <<T as digest::OutputSizeUser>::OutputSize as core::ops::Add>::Output: digest::generic_array::ArrayLength<u8>
        {
            stream: Box<dyn Stream<Item = Result<Bytes, Error>> + Unpin + Send + Sync>,
            hasher: DownloadHasher<T>,
        }

        impl<T> Stream for DownloadStreamHash<T>
        where
            T: Digest,
            <T as digest::OutputSizeUser>::OutputSize: core::ops::Add,
            <<T as digest::OutputSizeUser>::OutputSize as core::ops::Add>::Output: digest::generic_array::ArrayLength<u8>,
            T: Unpin,
            T: Clone,
        {
            type Item = Result<Bytes, Error>;

            fn poll_next(
                self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Option<Self::Item>> {
                let me = Pin::into_inner(self);

                match Pin::new(&mut me.stream).poll_next(cx) {
                    Poll::Ready(Some(Ok(data))) => {
                        // feed data to the hasher and then pass them back to the stream
                        me.hasher.update(&data);
                        Poll::Ready(Some(Ok(data)))
                    }
                    Poll::Ready(None) => {
                        // download is done, check the hash
                        match me.hasher.clone().finalize() {
                            Ok(_) => Poll::Ready(None),
                            Err(e) => Poll::Ready(Some(Err(e))),
                        }
                    }
                    // passthrough on errors and pendings
                    Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
                    Poll::Pending => Poll::Pending,
                }
            }
        }
    }
}

impl DownloadedArtifact {
    fn new(file: PathBuf, hashes: Hashes) -> Self {
        Self { file, hashes }
    }

    /// Path of the downloaded file.
    pub fn file(&self) -> &PathBuf {
        &self.file
    }

    #[cfg(feature = "hash-digest")]
    async fn hash<T>(&self, mut hasher: DownloadHasher<T>) -> Result<(), Error>
    where
        T: digest::Digest,
        <T as digest::OutputSizeUser>::OutputSize: core::ops::Add,
        <<T as digest::OutputSizeUser>::OutputSize as core::ops::Add>::Output:
            digest::generic_array::ArrayLength<u8>,
    {
        use tokio::io::AsyncReadExt;

        let mut file = File::open(&self.file).await?;
        let mut buffer = [0; HASH_BUFFER_SIZE];

        loop {
            let n = file.read(&mut buffer[..]).await?;
            if n == 0 {
                break;
            }
            hasher.update(&buffer[..n]);
        }

        hasher.finalize()
    }

    /// Check if the md5sum of the downloaded file matches the one provided by the server.
    ///
    /// Returns [`Error::MissingChecksum`] if the server did not provide one.
    #[cfg(feature = "hash-md5")]
    pub async fn check_md5(&self) -> Result<(), Error> {
        let hasher = DownloadHasher::new_md5(self.hashes.md5.clone())?;
        self.hash(hasher).await
    }

    /// Returns the expected md5sum of the downloaded file, if provided by the server.
    #[cfg(feature = "hash-md5")]
    pub fn md5(&self) -> Option<String> {
        self.hashes.md5.clone()
    }

    /// Check if the sha1sum of the downloaded file matches the one provided by the server.
    ///
    /// Returns [`Error::MissingChecksum`] if the server did not provide one.
    #[cfg(feature = "hash-sha1")]
    pub async fn check_sha1(&self) -> Result<(), Error> {
        let hasher = DownloadHasher::new_sha1(self.hashes.sha1.clone())?;
        self.hash(hasher).await
    }

    /// Returns the expected sha1sum of the downloaded file, if provided by the server.
    #[cfg(feature = "hash-sha1")]
    pub fn sha1(&self) -> Option<String> {
        self.hashes.sha1.clone()
    }

    /// Check if the sha256sum of the downloaded file matches the one provided by the server.
    ///
    /// Returns [`Error::MissingChecksum`] if the server did not provide one.
    #[cfg(feature = "hash-sha256")]
    pub async fn check_sha256(&self) -> Result<(), Error> {
        let hasher = DownloadHasher::new_sha256(self.hashes.sha256.clone())?;
        self.hash(hasher).await
    }

    /// Returns the expected sha256sum of the downloaded file, if provided by the server.
    #[cfg(feature = "hash-sha256")]
    pub fn sha256(&self) -> Option<String> {
        self.hashes.sha256.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn artifact(links: &str) -> serde_json::Result<ArtifactInternal> {
        serde_json::from_str(&format!(
            r#"{{"filename": "f", "size": 1, "_links": {}, "hashes": {{"sha1": "a", "md5": "b", "sha256": "c"}}}}"#,
            links
        ))
    }

    #[test]
    fn artifact_link_without_href() {
        // links without href are treated as missing
        let a = artifact(r#"{"download": {}}"#).unwrap();
        assert!(a.links.https.is_none() && a.links.http.is_none());
        let a = artifact(r#"{"download": {}, "download-http": {}}"#).unwrap();
        assert!(a.links.https.is_none() && a.links.http.is_none());

        let a = artifact(r#"{"download": {}, "download-http": {"href": "http://h/f"}}"#).unwrap();
        assert!(a.links.https.is_none());
        assert_eq!(a.links.http.unwrap().content, "http://h/f");

        // a missing md5sum href is ignored
        let a = artifact(r#"{"download": {"href": "https://h/f"}, "md5sum": {}}"#).unwrap();
        assert_eq!(a.links.https.as_ref().unwrap().content, "https://h/f");
        assert!(a.links.https.unwrap().md5sum.is_none());
    }

    #[test]
    fn artifact_links_as_list() {
        // hawkBit encodes the links of CBOR documents as a list
        let a = artifact(
            r#"[{"rel": "download", "href": "https://h/f"}, {"rel": "md5sum", "href": "https://h/f.MD5SUM"},
                {"rel": "download-http"}]"#,
        )
        .unwrap();
        let https = a.links.https.unwrap();
        assert_eq!(https.content, "https://h/f");
        assert_eq!(https.md5sum.as_deref(), Some("https://h/f.MD5SUM"));
        assert!(a.links.http.is_none());

        let a: ArtifactInternal = serde_json::from_str(
            r#"{"filename": "f", "links": [{"rel": "download", "href": "https://h/f"}]}"#,
        )
        .unwrap();
        assert_eq!(a.links.https.unwrap().content, "https://h/f");
    }

    #[test]
    fn optional_fields_are_accepted() {
        let deployment: Deployment = serde_json::from_str(r#"{"chunks": []}"#).unwrap();
        assert!(deployment.download.is_none() && deployment.update.is_none());
        assert!(deployment.maintenance_window.is_none());

        let chunk: ChunkInternal =
            serde_json::from_str(r#"{"part": "p", "name": "n", "version": "v"}"#).unwrap();
        assert!(chunk.artifacts.is_empty() && chunk.metadata.is_empty());
        assert_eq!(chunk.encrypted, None);
        let chunk: ChunkInternal = serde_json::from_str(
            r#"{"part": "p", "name": "n", "version": "v", "encrypted": true}"#,
        )
        .unwrap();
        assert_eq!(chunk.encrypted, Some(true));

        let a: ArtifactInternal = serde_json::from_str(r#"{"filename": "f"}"#).unwrap();
        assert_eq!(a.size, None);
        assert!(a.hashes.sha1.is_none() && a.hashes.md5.is_none() && a.hashes.sha256.is_none());
        assert!(a.links.http.is_none() && a.links.https.is_none());

        let a: ArtifactInternal =
            serde_json::from_str(r#"{"filename": "f", "hashes": {"md5": "b"}, "_links": {}}"#)
                .unwrap();
        assert_eq!(a.hashes.md5.as_deref(), Some("b"));
        assert!(a.hashes.sha1.is_none() && a.hashes.sha256.is_none());
    }

    #[test]
    fn checksums_are_lowercased() {
        let a: ArtifactInternal = serde_json::from_str(
            r#"{"filename": "f", "hashes": {"sha1": "AB12", "md5": "Cd34", "sha256": "EF56"}}"#,
        )
        .unwrap();
        assert_eq!(a.hashes.sha1.as_deref(), Some("ab12"));
        assert_eq!(a.hashes.md5.as_deref(), Some("cd34"));
        assert_eq!(a.hashes.sha256.as_deref(), Some("ef56"));
    }

    #[cfg(feature = "hash-md5")]
    #[tokio::test]
    async fn uppercase_checksum_matches() {
        let path = std::env::temp_dir().join(format!("hawkbitrs-empty-{}", std::process::id()));
        tokio::fs::write(&path, b"").await.unwrap();

        // md5 of an empty file
        let a: ArtifactInternal = serde_json::from_str(
            r#"{"filename": "f", "hashes": {"md5": "D41D8CD98F00B204E9800998ECF8427E"}}"#,
        )
        .unwrap();
        let downloaded = DownloadedArtifact::new(path.clone(), a.hashes);
        let result = downloaded.check_md5().await;
        tokio::fs::remove_file(&path).await.unwrap();
        result.unwrap();
    }

    #[test]
    fn artifact_size_is_signed_64_bit() {
        for size in [0i64, 5_000_000_000, -1] {
            let a: ArtifactInternal =
                serde_json::from_str(&format!(r#"{{"filename": "f", "size": {}}}"#, size)).unwrap();
            let artifact = Artifact::new(&a, Transport::default());
            assert_eq!(artifact.size(), Some(size));
        }
    }

    #[tokio::test]
    async fn download_without_link() {
        let a: ArtifactInternal = serde_json::from_str(r#"{"filename": "f"}"#).unwrap();
        let artifact = Artifact::new(&a, Transport::default());
        assert!(matches!(
            artifact.download_stream().await,
            Err(Error::MissingDownloadLink)
        ));
    }

    #[cfg(feature = "hash-md5")]
    #[tokio::test]
    async fn missing_md5() {
        let a: ArtifactInternal = serde_json::from_str(r#"{"filename": "f"}"#).unwrap();
        let artifact = Artifact::new(&a, Transport::default());
        assert_eq!(artifact.md5(), None);

        let downloaded = DownloadedArtifact::new(PathBuf::from("f"), Hashes::default());
        assert_eq!(downloaded.md5(), None);
        assert!(matches!(
            downloaded.check_md5().await,
            Err(Error::MissingChecksum(ChecksumType::Md5))
        ));
    }
}
