# JSON-RPC interface

Each running instance can expose a JSON-RPC 2.0 server over a Unix domain socket, using HTTP/1.1 `POST` requests. It's enabled by default when built with the `jsonrpc` Cargo feature (included in the default feature set) and works alongside [ubus](ubus.md) when both are active.

## Socket path and permissions

The socket path depends on the platform unless overridden in `[status]`:

| Platform | Default socket path |
| --- | --- |
| Linux | `/run/unravel/<instance>.sock` |
| FreeBSD | `/var/run/unravel/<instance>.sock` |
| macOS | `/tmp/unravel/<instance>.sock` |

Socket permissions are set to `0660`, so only the user and group running `unravel` can connect. The socket file is removed on clean shutdown, and stale sockets from a previous crash are replaced on startup (a live socket owned by another process is rejected).

To change the path or disable the socket:

```toml
[status]
enabled = true
socket = "/run/unravel/wan.sock"
```

## Calling methods

Send a JSON-RPC 2.0 request as an HTTP `POST` over the Unix socket:

```sh
curl --unix-socket /run/unravel/wan.sock http://localhost \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","method":"status","id":1}'
```

Batch requests are supported too:

```sh
curl --unix-socket /run/unravel/wan.sock http://localhost \
  -H 'Content-Type: application/json' \
  -d '[{"jsonrpc":"2.0","method":"status","id":1},{"jsonrpc":"2.0","method":"reflectors","id":2}]'
```

## Methods

Three read-only methods are available, none taking arguments:

- `status` — current snapshot of the instance, shapers, traffic and delay
- `history` — last ten minutes of each direction in 2-second slots
- `reflectors` — probe statistics for each active and candidate reflector

The `result` object for each method uses the exact same fields and units as the [ubus interface](ubus.md).
