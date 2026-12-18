// Copyright (C) 2022-present The NetGauze Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
// implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Print BMP messages as JSON, one per line.
//!
//! Listen mode (default): accept BMP sessions on `-a/-p`.
//! Connect mode (`--connect`): dial each target instead, binding `-a/-p` as
//! the source address.
//!
//! stdout carries only `Received:` and `Event:` lines; tracing logs go to
//! stderr and are filtered by `--log-level`. REST endpoints: see common/mod.rs.

#[path = "common/mod.rs"]
mod common;

use std::sync::Arc;

use axum::Router;
use clap::Parser;

use netgauze_bmp_pkt::BmpMessage;
use netgauze_bmp_pkt::codec::BmpCodecDecoderError;

use common::{BoxError, CommonArgs, EventOut, Handler, Session};

#[derive(Parser)]
#[command(about = "Print BMP messages received from BMP speakers")]
struct Cli {
    #[command(flatten)]
    common: CommonArgs,
}

struct Printer;

impl Printer {
    fn print(session: &Session, kind: &str, value: String) {
        println!(
            "Received: {{\"{kind}\":{{\"conn\":{},\"tag\":{},\"value\":{value}}}}}",
            session.id,
            serde_json::to_string(&session.addr).unwrap(),
        );
    }
}

impl Handler for Printer {
    fn on_message(&self, session: &Session, msg: &BmpMessage) {
        Self::print(session, "Ok", serde_json::to_string(msg).unwrap());
    }

    fn on_decode_error(&self, session: &Session, err: &BmpCodecDecoderError) {
        Self::print(session, "Err", serde_json::to_string(err).unwrap());
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let cli = Cli::parse();
    common::init_tracing(cli.common.log_level);
    let server = common::start(
        "print-bmp",
        &cli.common,
        Arc::new(Printer),
        EventOut::Stdout,
        Router::new(),
    )
    .await?;
    server.await??;
    Ok(())
}
