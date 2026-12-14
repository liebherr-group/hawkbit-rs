// Copyright 2026, Liebherr Digital Development Center GmbH.
// SPDX-License-Identifier: MIT OR Apache-2.0

use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use anyhow::Result;
use hawkbit::ddi::{Client, ClientAuthorization, Error, Execution, Finished, ServerEvent};
use structopt::StructOpt;
use tokio::time::sleep;

#[derive(StructOpt, Debug)]
#[structopt(name = "websocket example")]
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

    let ddi = Client::builder(&opt.url, &opt.tenant, &opt.controller)
        .authorization(ClientAuthorization::TargetToken(opt.key))
        .build()?;

    loop {
        match ddi.wait_for_update().await {
            Ok(ServerEvent::Update(update)) => {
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
                update
                    .send_feedback(Execution::Closed, Finished::Success, None, vec![])
                    .await?;
            }
            Ok(ServerEvent::Confirmation(confirmation)) => {
                println!("Confirming update");
                confirmation.confirm(None, vec![]).await?;
            }
            Ok(ServerEvent::Cancel(cancel)) => {
                println!("Action to cancel: {}", cancel.fetch().await?.stop_id());
                cancel.send_cancel_success(None, vec![]).await?;
            }
            Ok(ServerEvent::ConfigRequest(request)) => {
                let data = HashMap::from([("HwRevision".to_string(), "1.0".to_string())]);
                request.upload(None, data).await?;
            }
            Ok(_) => {}
            // The stream is gone (or the server does not offer one): retry later.
            Err(e @ Error::Websocket(_)) => {
                eprintln!("{e}");
                sleep(Duration::from_secs(10)).await;
            }
            Err(e) => return Err(e.into()),
        }
    }
}
