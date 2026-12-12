//! What the tests need from the daemon's side, which the companion itself
//! never links: the `fabric` binary, and a daemon started in process beside a
//! companion.
//!
//! The binary belongs to the core package, so `CARGO_BIN_EXE_fabric` is not
//! set for this crate's tests. Build it on first use and ask Cargo where it
//! wrote the executable. The test runner may execute from a separate build
//! directory.

#![allow(dead_code)]

use std::{path::Path, process::Command, sync::OnceLock};

pub fn fabric_bin() -> &'static str {
    static PATH: OnceLock<String> = OnceLock::new();
    PATH.get_or_init(|| {
        let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
        let output = Command::new(cargo)
            .args([
                "build",
                "--locked",
                "-p",
                "fabric",
                "--bin",
                "fabric",
                "--message-format=json",
            ])
            .output()
            .expect("cargo builds the fabric binary");
        let messages = String::from_utf8(output.stdout).expect("Cargo output is UTF-8");
        assert!(
            output.status.success(),
            "building the fabric binary failed:\n{}\n{messages}",
            String::from_utf8_lossy(&output.stderr),
        );
        let path = messages
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|message| {
                message["reason"] == "compiler-artifact"
                    && message["target"]["name"] == "fabric"
                    && message["executable"].is_string()
            })
            .and_then(|message| message["executable"].as_str().map(str::to_owned))
            .expect("Cargo reports the fabric executable");
        assert!(Path::new(&path).is_file(), "no fabric binary at {path}");
        path
    })
}

/// A deployed fabric binary from before the process boundary, for the mixed
/// matrix: `FABRIC_OLD_BIN` names it. `None` skips those cases loudly.
pub fn old_fabric_bin() -> Option<String> {
    std::env::var("FABRIC_OLD_BIN")
        .ok()
        .filter(|path| !path.is_empty())
}

/// A daemon and its companion, started together in one process.
///
/// The harness shape for every test that needs sync: the daemon delegates, the
/// companion in this process owns it, and both go through the same two
/// sockets production uses. Derefs to the node so a test reads ids, addresses
/// and state as before; `shutdown` stops the companion first so the lease is
/// free before the daemon goes.
pub struct HostedNode {
    node: fabric::daemon::FabricNode,
    companion: Option<fabric_sync::CompanionHandle>,
}

impl HostedNode {
    pub async fn start(home: fabric_config::FabricHome) -> anyhow::Result<Self> {
        Self::start_with_options(home, fabric::daemon::DaemonOptions::default()).await
    }

    pub async fn start_with_options(
        home: fabric_config::FabricHome,
        options: fabric::daemon::DaemonOptions,
    ) -> anyhow::Result<Self> {
        let node =
            fabric::daemon::FabricNode::start_with_daemon_options(home.clone(), options).await?;
        let handle = fabric_sync::companion::start(home).await?;
        handle
            .wait_until_active(std::time::Duration::from_secs(30))
            .await?;
        Ok(Self {
            node,
            companion: Some(handle),
        })
    }

    pub fn node(&self) -> &fabric::daemon::FabricNode {
        &self.node
    }

    pub fn companion(&self) -> Option<&fabric_sync::CompanionHandle> {
        self.companion.as_ref()
    }

    /// The engine, wherever it runs, for a test that drives a pass on purpose.
    pub async fn engine(
        &self,
    ) -> Option<std::sync::Arc<fabric_sync::SyncEngine<fabric_sync::IpcSyncTransport>>> {
        match &self.companion {
            Some(companion) => companion.engine().await,
            None => None,
        }
    }

    pub async fn shutdown(self) -> anyhow::Result<()> {
        if let Some(companion) = self.companion {
            companion.shutdown().await?;
        }
        self.node.shutdown().await
    }
}

impl std::ops::Deref for HostedNode {
    type Target = fabric::daemon::FabricNode;

    fn deref(&self) -> &Self::Target {
        &self.node
    }
}
