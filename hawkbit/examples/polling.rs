// Copyright 2020, Collabora Ltd.
// SPDX-License-Identifier: MIT OR Apache-2.0

use std::collections::HashMap;
use std::path::Path;

use anyhow::Result;
use hawkbit::ddi::{Client, ClientAuthorization, Execution, Finished};
use structopt::StructOpt;
use tokio::time::sleep;

#[derive(StructOpt, Debug)]
#[structopt(name = "polling example")]
struct Opt {
    url: String,
    controller: String,
    key: String,
    #[structopt(short, long, default_value = "DEFAULT")]
    tenant: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    let opt = Opt::from_args();

    let auth = ClientAuthorization::TargetToken(opt.key);
    let ddi = Client::new(
        &opt.url,
        &opt.tenant,
        &opt.controller,
        auth,
        None,
        None,
        None,
    )?;

    loop {
        let reply = ddi.poll().await?;
        dbg!(&reply);

        if let Some(request) = reply.config_data_request() {
            println!("Uploading config data");
            let data = HashMap::from([("HwRevision".to_string(), "1.0".to_string())]);

            request.upload(None, data).await?;
        }

        if let Some(update) = reply.update() {
            println!("Pending update");

            let update = update.fetch().await?;
            dbg!(&update);

            update
                .send_feedback(
                    Execution::Proceeding,
                    Finished::None,
                    None,
                    vec!["Downloading"],
                )
                .await?;

            let artifacts = update.download(Path::new("./download/")).await?;
            dbg!(&artifacts);

            #[cfg(feature = "hash-digest")]
            for artifact in artifacts {
                #[cfg(feature = "hash-md5")]
                artifact.check_md5().await?;
                #[cfg(feature = "hash-sha1")]
                artifact.check_sha1().await?;
                #[cfg(feature = "hash-sha256")]
                artifact.check_sha256().await?;
            }

            update
                .send_feedback(Execution::Closed, Finished::Success, None, vec![])
                .await?;
        }

        if let Some(cancel_action) = reply.cancel_action() {
            println!(
                "Action to cancel: {}",
                cancel_action.fetch().await?.stop_id()
            );

            cancel_action
                .send_feedback(
                    Execution::Proceeding,
                    Finished::None,
                    None,
                    vec!["Cancelling"],
                )
                .await?;

            cancel_action
                .send_feedback(Execution::Closed, Finished::Success, None, vec![])
                .await?;

            println!("Action cancelled");
        }

        // Fall back to a default when the server gives no polling interval
        let t = reply
            .polling_sleep()?
            .unwrap_or(std::time::Duration::from_secs(30));
        sleep(t).await;
    }
}
