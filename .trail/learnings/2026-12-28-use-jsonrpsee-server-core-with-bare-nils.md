---
title: Use jsonrpsee server-core with bare hyper HTTP/1.1 for Unix status RPC
author: Nils
date: 2026-12-28
branch: feat/unix-status-rpc
id: l-c010a5af
scope: repo
status: active
src: agent
touches:
  - Cargo.lock
  - Cargo.toml
  - README.md
  - src/app.rs
  - src/main.rs
  - src/measurement/model.rs
  - src/runtime.rs
  - src/settings/mod.rs
  - src/status.rs
---

## Decided
- Use `jsonrpsee` (`features = ["server-core", "jsonrpsee-types"]`) paired with bare `hyper` (`http1`, `server`) + `http-body-util` and a small `TokioIo` wrapper over `tokio::net::UnixListener`, gated behind the optional `jsonrpc` Cargo feature.
- Keeps `RpcModule` for maintainable method registration and standard JSON-RPC 2.0 handling while supporting `curl --unix-socket` and HTTP JSON-RPC clients (+28 crates, +244 KiB stripped release binary; 0 bytes when built without `jsonrpc`).
- Socket permissions are capped at `0o660` so future mutating/control RPC methods are not exposed world-readable.
- In the code: `Cargo.toml`, `src/status/rpc.rs`, `src/status/mod.rs`, `src/settings/mod.rs`.

## Tried and ruled out
- Full `jsonrpsee` `server` feature (`serve_with_graceful_shutdown` / `to_service_builder()`): pulls in +57 crates / +553 KiB including `h2`, `hyper-util`, `soketto`, and duplicate `rand`/`getrandom`/`digest` major versions; WebSocket subscriptions have no parity with OpenWrt's `rpcd`/LuCI HTTP polling model anyway.
- Raw NDJSON over Unix socket (`server-core` only, +22 crates / +98 KiB): breaks `curl --unix-socket` and HTTP JSON-RPC tooling, and `nc -U` behaves inconsistently across BusyBox/BSD/GNU.
- Bare `hyper` + custom `serde_json` dispatcher (no `jsonrpsee`, +8 crates / +179 KiB): saves 20 crates and ~65 KiB, but shifts JSON-RPC method/parameter dispatch maintenance onto hand-rolled glue code.
