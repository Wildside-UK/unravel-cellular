---
title: Ask before keeping tests; remove temporary dev tests by default
author: Nils
date: 2026-12-21
branch: master
id: l-ebafbc5d
scope: repo
status: active
src: agent
touches:
  - dist/laws/cake.lua
  - docs/ubus.md
  - examples/laws/minimal.lua
  - src/app.rs
  - src/law/context.rs
  - src/law/script/lua.rs
  - src/law/script/mod.rs
  - src/law/sqma.rs
  - src/measurement/engine.rs
  - src/measurement/icmp.rs
---

## Decided
- Use temporary unit tests during development when helpful to verify behavior, then remove them by default before committing.
- Do not treat this as "never add tests": if a test genuinely protects critical behavior (not implementation details) and is worth the maintenance and review cost, ask the maintainer first before keeping it when reporting on the work.

## Tried and ruled out
- Leaving exhaustive agent-written unit tests in diffs by default: they often test code structure rather than behavior, outweigh production code, and create unnecessary review and maintenance burden.

## Watch out
- After removing temporary tests, run `cargo check --all-targets`, `cargo check --no-default-features`, and `cargo clippy --all-targets` to catch any dead-code warnings on helpers that were only called by tests.
- In the code: `src/platform/linux.rs`, `src/runtime.rs`, `src/reflector_manager/mod.rs`.
