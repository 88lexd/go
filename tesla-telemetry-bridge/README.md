# Tesla Telemetry Bridge

A lightweight, self-hosted Go service that subscribes to Tesla's official [`teslamotors/fleet-telemetry`](https://github.com/teslamotors/fleet-telemetry) ZeroMQ (ZMQ) publisher and translates vehicle telemetry records into Tesla's legacy WebSocket streaming protocol (`/streaming/`) for **TeslaMate**.

## Architecture

```text
Tesla Vehicle
   │  (mTLS / Protobuf)
   ▼
teslamotors/fleet-telemetry (DigitalOcean droplet, ZMQ PUB :5555)
   │  (ZeroMQ over Tailscale MagicDNS: tcp://digi-ocean:5555)
   ▼
tesla-telemetry-bridge (Kubernetes Pod + Tailscale sidecar, WS :4460)
   │  (WebSocket /streaming/: control:hello, data:subscribe_oauth, data:update)
   ▼
TeslaMate (TESLA_WSS_HOST=ws://<service>:4460, TESLA_WSS_USE_VIN=true)
```

### Features

- **Zero CGO / Static Binary:** Uses pure-Go ZeroMQ (`github.com/go-zeromq/zmq4`), compiling into a small `distroless/static` non-root container image.
- **Auto-detects Payload Encoding:** Supports both default binary Protobuf payloads (`transmit_decoded_records: false`) and ProtoJSON payloads (`transmit_decoded_records: true`) from `teslamotors/fleet-telemetry`.
- **Resilient Startup & Reconnect:** Automatically retries ZMQ connections with exponential backoff while the Tailscale sidecar initializes or reconnects.
- **Stateful Per-VIN Merging:** Fleet Telemetry emits partial field batches; the bridge maintains the latest merged snapshot per VIN and emits complete CSV `data:update` frames in the exact column order TeslaMate subscribes to.
- **Kubernetes Probes & Diagnostics:** Exposes `/healthz` (liveness), `/readyz` (ZMQ connection readiness), and `/status` (JSON metrics).

## Fleet Telemetry → TeslaMate Field Mapping

| TeslaMate Column | Fleet Telemetry Field(s) | Notes |
|---|---|---|
| `speed` | `VehicleSpeed` | Rounded integer (mph) |
| `odometer` | `Odometer` | Miles (2 decimal places) |
| `soc` | `BatteryLevel` (fallback: `Soc`) | Rounded integer (%) |
| `elevation` | *(empty)* | Not emitted by Fleet Telemetry |
| `est_heading`, `heading` | `GpsHeading` | Rounded integer (degrees) |
| `est_lat`, `est_lng` | `Location` | Decimal degrees (supports `LocationValue` & string format) |
| `power` | `PackVoltage` × `PackCurrent` / 1000 | kW; falls back to `-DCChargingPower` / `-ACChargingPower` |
| `shift_state` | `Gear` (`ShiftState`) | `P`, `R`, `N`, `D`, or empty |
| `range` | `RatedRange` (fallback: `IdealBatteryRange`) | Miles |
| `est_range` | `EstBatteryRange` | Miles |

## Configuration (Environment Variables)

| Variable | Default | Description |
|---|---|---|
| `ZMQ_ENDPOINT` | `tcp://digi-ocean:5555` | Upstream `fleet-telemetry` ZeroMQ `PUB` endpoint |
| `ZMQ_TOPIC` | `""` (all topics) | Optional ZMQ topic prefix filter (only `V` / `*_V` vehicle topics are decoded) |
| `ZMQ_RECONNECT_MIN` | `2s` | Minimum reconnect backoff delay |
| `ZMQ_RECONNECT_MAX` | `30s` | Maximum reconnect backoff delay |
| `LISTEN_ADDR` | `:4460` | HTTP/WebSocket listen address |
| `AUTH_TOKEN` | `""` (disabled) | Optional bearer token checked against TeslaMate's `data:subscribe_oauth` `token` |
| `WS_CONNECTION_TIMEOUT` | `30` | Timeout value (seconds) advertised in `control:hello` |
| `WS_HEARTBEAT_INTERVAL` | `15s` | Interval for WebSocket ping keepalives (`0s` to disable) |
| `MIN_EMIT_INTERVAL` | `0s` | Optional minimum interval between emitted `data:update` frames per VIN |
| `INVERT_PACK_CURRENT` | `false` | Set `true` if `PackCurrent` sign is inverted for your vehicle |
| `LOG_LEVEL` | `info` | Log verbosity (`debug`, `info`, `warn`, `error`) |

## HTTP Endpoints

- `ws://<host>:4460/streaming/` — TeslaMate legacy WebSocket streaming endpoint (`TESLA_WSS_HOST`)
- `GET /healthz` — Liveness probe (returns `200 OK`)
- `GET /readyz` — Readiness probe (returns `200 OK` when ZMQ is connected, `503 Service Unavailable` when disconnected)
- `GET /status` — JSON diagnostics (uptime, ZMQ connection state, message/error counts, active subscribers, tracked VINs)

## Quick Start with `Makefile`

All common development, testing, and Docker build/push commands are wrapped in the [Makefile](./Makefile). Run `make` (or `make help`) to see every target:

```bash
cd /home/alex/code/git/go/tesla-telemetry-bridge
make help
```

Common overrides (defaults shown):

```bash
make run ZMQ_ENDPOINT=tcp://digi-ocean:5555 LOG_LEVEL=debug
make docker-build IMAGE_TAG=v0.1.0
make docker-push IMAGE_TAG=v0.1.0
```

## Local Development & Testing

```bash
cd /home/alex/code/git/go/tesla-telemetry-bridge

# Run unit and end-to-end ZMQ -> WebSocket tests (with race detector)
make test

# Run go vet
make vet

# Build static binary to bin/tesla-telemetry-bridge
make build

# Run locally against your DigitalOcean fleet-telemetry instance (with Tailscale running on your laptop)
make run
```

Check `/healthz`, `/readyz`, and `/status` in another terminal:

```bash
make status
```

## Build and Push Image to Docker Hub (`88lexd/tesla-telemetry-bridge`)

### 1. Build the Docker Image Locally

Tag with a semantic version (matching the Helm chart `values.yaml`) as well as `latest`:

```bash
cd /home/alex/code/git/go/tesla-telemetry-bridge

# Build for the current host architecture (defaults to IMAGE_TAG=v0.1.0)
make docker-build

# Or specify a new tag
make docker-build IMAGE_TAG=v0.2.0
```

> **Building & pushing for Multi-Arch (e.g. `linux/amd64,linux/arm64`):**
> ```bash
> docker login
> make docker-buildx-push IMAGE_TAG=v0.1.0
> ```

### 2. Smoke-Test the Built Container Locally

```bash
make docker-run
```

In another terminal, verify the HTTP probes respond:

```bash
make status
```

Stop the test container with `Ctrl+C`.

### 3. Login and Push to Docker Hub

```bash
# Authenticate to Docker Hub (enter your 88lexd credentials / Personal Access Token)
docker login

# Push both the versioned tag and latest tag
make docker-push

# Or for a specific version
make docker-push IMAGE_TAG=v0.2.0
```

Once pushed, the image will be available at:
https://hub.docker.com/r/88lexd/tesla-telemetry-bridge

### 4. Deploy via Helm / Argo CD

Update `bridge.image.tag` in `/home/alex/code/git/website-astro/infra/charts/teslamate/values.yaml` whenever you publish a new version tag, then follow the deployment instructions in `/home/alex/code/git/website-astro/infra/charts/teslamate/README.md`.

## Recommended `fleet-telemetry` Configuration on DigitalOcean

Ensure your `fleet-telemetry` server on `digi-ocean` has the ZMQ dispatcher bound on port `5555` (listening on its Tailscale interface or `0.0.0.0:5555` firewalled to Tailscale only):

```json
{
  "records": {
    "V": ["zmq"]
  },
  "zmq": {
    "addr": "tcp://0.0.0.0:5555"
  }
}
```

And make sure your vehicle's `fleet_telemetry_config` includes the fields TeslaMate uses:
`VehicleSpeed`, `Odometer`, `BatteryLevel`, `Soc`, `Location`, `GpsHeading`, `Gear`, `RatedRange`, `EstBatteryRange`, `PackVoltage`, `PackCurrent`, `ACChargingPower`, `DCChargingPower`.
