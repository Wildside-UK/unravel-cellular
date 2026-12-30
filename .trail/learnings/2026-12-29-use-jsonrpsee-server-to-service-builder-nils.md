---
title: Use jsonrpsee server to_service_builder for Unix status RPC
author: Nils
date: 2026-12-29
branch: feat/unix-status-rpc
id: l-c1847e7d
scope: repo
status: active
replaces: l-c010a5af
src: agent
touches:
  - Cargo.lock
  - Cargo.toml
  - src/status/rpc.rs
  - src/status/mod.rs
  - src/settings/mod.rs
---

## Decided
- Use `jsonrpsee` (`features = ["server"]`, `default-features = false`) with `Server::builder().set_config(...).to_service_builder()` and `serve_with_graceful_shutdown` over `tokio::net::UnixListener`, gated behind the optional `jsonrpc` Cargo feature.
- Lets `jsonrpsee` own HTTP handling, batching, connection limits, request/response size caps, and timeouts instead of maintaining custom HTTP/JSON-RPC glue (~170 LOC total vs 343 LOC). Binary size is ~2.25 MiB (+553 KiB on generic Unix; 0 bytes on OpenWrt builds without `jsonrpc`).
- Socket permissions are capped at `0o660` via `fs::set_permissions` after `UnixListener::bind`, without staging-directory or `umask 0000` workarounds.
- In the code: `Cargo.toml`, `src/status/rpc.rs`, `src/status/mod.rs`, `src/settings/mod.rs`.

## Tried and ruled out
- `jsonrpsee` `server-core` + bare `hyper` (`http1`, `server`): saves ~300 KiB and ~29 crates, but required hand-rolling HTTP handling, batching, size limits, and timeouts (~343 LOC in `src/status/rpc.rs`), which proved overengineered and high-maintenance.
- Raw NDJSON over Unix socket (`server-core` only): breaks `curl --unix-socket` and HTTP JSON-RPC tooling.
