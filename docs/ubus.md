# ubus interface

Each running instance registers a ubus object called `unravel.<instance>`, so the default instance is `unravel.wan`. The object only shows up when ubusd is running, which in practice means OpenWrt. The package's rpcd ACL, `unravel`, grants read access to all three methods on every instance.

```sh
ubus list 'unravel.*'
ubus call unravel.wan status
ubus call unravel.wan history
ubus call unravel.wan reflectors
```

None of the methods take arguments. Rates are in kbit/s and delays in microseconds, all as whole numbers. If a field doesn't have a value yet, it's left out instead of being sent as `null`. The arrays in `history` are the exception.

## status

The current state of the instance.

```json
{
	"version": "0.6.0-rc1",
	"instance": "wan",
	"law": "sqma",
	"dry_run": false,
	"uptime": 25,
	"healthy": true,
	"reflectors": 4,
	"download": {
		"interface": "ifb4wan",
		"base_kbps": 50000,
		"min_kbps": 10000,
		"rate_kbps": 30000,
		"traffic_kbps": 0,
		"delay_us": 159,
		"delay_threshold_us": 15000
	},
	"upload": {
		"interface": "wan",
		"base_kbps": 10000,
		"min_kbps": 2000,
		"rate_kbps": 6000,
		"traffic_kbps": 0,
		"delay_us": 212,
		"delay_threshold_us": 15000
	}
}
```

| Field | Meaning |
| --- | --- |
| `version` | The unRAVEL version |
| `instance` | The instance name |
| `law` | `sqma` or `script` |
| `dry_run` | Whether dry run is on |
| `uptime` | Seconds since the instance started |
| `healthy` | Whether all monitored interfaces (and the shapers on shaping interfaces) are healthy |
| `link_issues` | Only present when `healthy` is `false`; maps each unhealthy interface name to its issue (`missing`, `admin_down`, `no_carrier` or `no_shaper`) |
| `reflectors` | How many active reflectors are answering |
| `download`, `upload` | One table for each direction. A direction with its interface set to `none` is left out |

Each direction has these fields.

| Field | Meaning |
| --- | --- |
| `interface` | The interface with the CAKE qdisc |
| `base_kbps`, `min_kbps` | The configured base and minimum rates |
| `max_kbps` | The ceiling, only when you've set `download_max_percent` or `upload_max_percent` |
| `rate_kbps` | The rate last set on CAKE. In dry run, it's the rate unRAVEL would have set |
| `traffic_kbps` | The latest measured load |
| `delay_us` | The latest delay above baseline that the law reported |
| `delay_threshold_us` | The delay the law reacts to, if it uses a single threshold |

SQMA reports both delay fields. A Lua law reports them with `ctx:report_delay(direction, delay_ms, threshold_ms)`, where `threshold_ms` can be `nil`. If the law never calls it, the delay fields are missing.

## history

The last ten minutes of each direction in 2-second slots, oldest first. Upload has the same arrays as download. The arrays start empty when the instance starts and hold up to 300 slots.

```json
{
	"interval": 2,
	"window": 600,
	"download": {
		"rate_kbps": [ 10000, 10000, 30000, 30000 ],
		"traffic_kbps": [ 0, 0, 0, 0 ],
		"delay_us": [ null, null, 285, 273 ]
	}
}
```

| Field | Meaning |
| --- | --- |
| `interval` | Seconds per slot |
| `window` | Seconds covered by a full set of slots |
| `rate_kbps` | The rate at the end of each slot |
| `traffic_kbps` | The mean load during each slot |
| `delay_us` | The mean of the law's delay reports during each slot. Left out if the law has never reported a delay |

A slot without a value is `null`. For example, `delay_us` is `null` before the reflectors start answering.

## reflectors

Every reflector the instance is using or trying out, with the active ones first. The figures cover the last 20 probes to each reflector.

```json
{
	"reflectors": [
		{
			"reflector": "109.224.229.159:2112",
			"protocol": "irtt",
			"role": "active",
			"ready": true,
			"probes": 20,
			"loss_pct": 0,
			"rtt_us": 31639,
			"rtt_avg_us": 31396,
			"rtt_min_us": 29592,
			"jitter_us": 1341,
			"last_reply_ms": 459,
			"one_way": "usable"
		},
		{
			"reflector": "185.228.168.9",
			"protocol": "icmp-timestamps",
			"role": "candidate",
			"ready": false
		}
	]
}
```

| Field | Meaning |
| --- | --- |
| `reflector` | The IP address, or `ip:port` for IRTT |
| `protocol` | `irtt`, `icmp-timestamps` or `icmp-echo` |
| `role` | `active` if the law uses it, `candidate` if unRAVEL is trying it as a replacement |
| `ready` | For ICMP, whether the reflector has replied. For IRTT, whether the session is up |
| `probes` | How many probes the figures cover, up to 20 |
| `loss_pct` | The percentage of those probes that got no reply |
| `rtt_us` | The RTT of the latest probe. Left out if that probe was lost |
| `rtt_avg_us`, `rtt_min_us` | The mean and lowest RTT of the replies |
| `jitter_us` | The mean difference between consecutive RTTs |
| `last_reply_ms` | Milliseconds since the last reply |
| `one_way` | IRTT and ICMP timestamps only. Whether the latest reply's one-way delay was usable |

`one_way` is `usable` or `reference_changed`, the latter meaning unRAVEL started a new one-way baseline. Otherwise it gives the reason the one-way delay was rejected: `invalid_rtt`, `inconsistent_timestamps`, `directional_discontinuity`, `local_clock_step` or `out_of_order`.

The probe fields only appear once the reflector has a result.
