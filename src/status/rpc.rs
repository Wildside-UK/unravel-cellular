// SPDX-FileCopyrightText: 2026-Present Nils Andreas Svee mailto:contact@lochnair.net (github @Lochnair)
//
// SPDX-License-Identifier: MPL-2.0

//! Generic Unix domain socket JSON-RPC 2.0 status server backed by `jsonrpsee`.

use std::{
    fs::{self, Permissions},
    io::ErrorKind,
    os::unix::fs::{FileTypeExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::Context;
use jsonrpsee::{
    Methods, ResponsePayload, RpcModule,
    server::{
        BatchRequestConfig, Server, ServerConfig, serve_with_graceful_shutdown, stop_channel,
    },
};
use log::{debug, info, warn};
use tokio::{net::UnixListener, sync::Semaphore, task::JoinSet, time};

use super::{Method, State};

const MAX_CONNECTIONS: u32 = 32;
const MAX_REQUEST_BYTES: u32 = 64 * 1024;
const MAX_RESPONSE_BYTES: u32 = 4 * 1024 * 1024;
const MAX_BATCH_ITEMS: u32 = 32;
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);
const SOCKET_MODE: u32 = 0o660;

pub(super) struct RpcServer {
    listener: UnixListener,
    methods: Methods,
    _guard: SocketGuard,
}

struct SocketGuard(PathBuf);

impl Drop for SocketGuard {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_file(&self.0)
            && error.kind() != ErrorKind::NotFound
        {
            warn!(
                "Failed to remove status socket {}: {error}",
                self.0.display()
            );
        }
    }
}

impl RpcServer {
    pub(super) fn new(state: Arc<State>, path: PathBuf) -> anyhow::Result<Self> {
        let listener = bind_unix_socket(&path)?;
        let guard = SocketGuard(path.clone());
        let methods = build_methods(state)?;
        info!("Publishing JSON-RPC status on {}", path.display());
        Ok(Self {
            listener,
            methods,
            _guard: guard,
        })
    }

    pub(super) async fn run(self) -> anyhow::Result<()> {
        let Self {
            listener,
            methods,
            _guard,
        } = self;
        let (stop_handle, _server_handle) = stop_channel();
        let config = ServerConfig::builder()
            .http_only()
            .max_connections(MAX_CONNECTIONS)
            .max_request_body_size(MAX_REQUEST_BYTES)
            .max_response_body_size(MAX_RESPONSE_BYTES)
            .set_batch_request_config(BatchRequestConfig::Limit(MAX_BATCH_ITEMS))
            .build();
        let svc_builder = Server::builder().set_config(config).to_service_builder();
        let connection_limit = Arc::new(Semaphore::new(MAX_CONNECTIONS as usize));
        let mut connections = JoinSet::new();

        loop {
            while connections.try_join_next().is_some() {}
            let Ok(permit) = Arc::clone(&connection_limit).acquire_owned().await else {
                unreachable!("connection_limit semaphore is never closed");
            };
            let (sock, _) = match listener.accept().await {
                Ok(accepted) => accepted,
                Err(error) => {
                    drop(permit);
                    match error.kind() {
                        ErrorKind::Interrupted => {}
                        ErrorKind::ConnectionAborted => {
                            debug!("Status RPC connection aborted before accept: {error}");
                        }
                        _ => {
                            warn!("Failed to accept status RPC connection: {error}");
                            time::sleep(ACCEPT_ERROR_BACKOFF).await;
                        }
                    }
                    continue;
                }
            };
            let svc = svc_builder
                .clone()
                .build(methods.clone(), stop_handle.clone());
            let stopped = stop_handle.clone().shutdown();
            connections.spawn(async move {
                let _permit = permit;
                if let Err(error) = serve_with_graceful_shutdown(sock, svc, stopped).await {
                    debug!("Status RPC connection closed with error: {error}");
                }
            });
        }
    }
}

fn build_methods(state: Arc<State>) -> anyhow::Result<Methods> {
    let mut module = RpcModule::new(state);
    for &method in Method::ALL {
        module.register_method(method.name(), move |_, state, _| {
            ResponsePayload::success(state.call(method))
        })?;
    }
    Ok(module.into())
}

fn bind_unix_socket(path: &Path) -> anyhow::Result<UnixListener> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("Creating status socket directory {}", parent.display()))?;
    }
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            anyhow::ensure!(
                meta.file_type().is_socket(),
                "Status socket path {} already exists and is not a socket",
                path.display()
            );
            match std::os::unix::net::UnixStream::connect(path) {
                Ok(_) => anyhow::bail!("Status socket {} is already in use", path.display()),
                Err(error) if error.kind() == ErrorKind::ConnectionRefused => {
                    if let Err(remove_err) = fs::remove_file(path)
                        && remove_err.kind() != ErrorKind::NotFound
                    {
                        return Err(remove_err).with_context(|| {
                            format!("Removing stale status socket {}", path.display())
                        });
                    }
                }
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(error).with_context(|| {
                        format!("Probing existing status socket {}", path.display())
                    });
                }
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error)
                .with_context(|| format!("Checking status socket path {}", path.display()));
        }
    }

    let listener = UnixListener::bind(path)
        .with_context(|| format!("Binding status socket {}", path.display()))?;
    if let Err(error) = fs::set_permissions(path, Permissions::from_mode(SOCKET_MODE)) {
        let _ = fs::remove_file(path);
        return Err(error).with_context(|| {
            format!(
                "Setting permissions {:o} on status socket {}",
                SOCKET_MODE,
                path.display()
            )
        });
    }
    Ok(listener)
}
