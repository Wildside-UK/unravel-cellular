---
title: Drop schemars; use --uci-json coercion and --script-schema
author: Lochnair
date: 2026-12-29
id: l-afb8c4e7
scope: repo
status: active
src: agent
touches:
  - dist/openwrt/unravel-uci.uc
  - src/settings/coerce.rs
  - src/law/script/config.rs
---

## Decided
- Drop `schemars` completely instead of shipping it at runtime or committing a dev-dep golden `schema.json`.
- Built-in router UIs (`luci-app-unravel` and OPNsense) hand-craft their built-in views and only need dynamic runtime schemas for user-editable script laws, served directly by `unravel --script-schema <path>`.
- Keep UCI syntax and section topology outside `unravel` in `dist/openwrt/unravel-uci.uc` (emitting raw UCI strings/lists), and coerce string scalars / single-item lists behind `--uci-json` in `src/settings/coerce.rs` (`LooseValue`) plus `table_field` unflattening/coercion for `law.script` in `src/law/script/config.rs`.
- Put OS-specific config checks in `platform::validate_settings` (`src/platform/{linux,freebsd,macos}.rs`) instead of `#[cfg(target_os)]` / `#[serde(skip)]` gates on `Settings` structs.

## Tried and ruled out
- Dev-dependency `schemars` with a committed `src/settings/schema.json` and `project()` keyword stripper: ~97% of the ~38 KiB compressed savings came from dropping runtime `schemars`, not stripping JSON keywords (~1.3 KiB compressed). Stripping lost built-in UI/validation metadata, silently dropped unhandled keywords like `anyOf`/`additionalProperties`, added `UNRAVEL_BLESS` golden-file churn, and broke when OS/feature-gated settings fields differed across targets.
- Keeping `unravel-uci.uc` as a JSON Schema interpreter with regex number coercion: duplicated type/flattening logic in `ucode`, spawned an extra `unravel` subprocess per instance on boot, and hit numeric edge cases (`.5`, `1e500`).

## Watch out
- Serde buffers internally tagged enums (`#[serde(tag = "...")]`, such as `MeasurementTarget`) through `deserialize_any`, which bypasses `LooseValue`'s scalar coercions. If an internally tagged config enum ever adds a non-string field, give it explicit coercion or custom `Deserialize`.
- Keep `--uci-json` opt-in and `.json`-only so normal JSON and TOML configs stay strictly typed.
- `luci-app-unravel` (`root/usr/share/rpcd/ucode/luci.unravel`) calls `--script-schema <path>` and returns `json(output)` directly rather than unwrapping `.properties.law.properties.script`.
