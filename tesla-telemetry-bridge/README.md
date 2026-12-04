# Tesla Telemetry Bridge

## Purpose

**Tesla Telemetry Bridge** is a self-hosted Go gateway that bridges Tesla's official [`teslamotors/fleet-telemetry`](https://github.com/teslamotors/fleet-telemetry) server into an unmodified **TeslaMate** instance — with **\$0 Fleet API polling costs** and **zero reliance on Tesla's unofficial Owner API**.

Out of the box, `teslamotors/fleet-telemetry` and TeslaMate cannot talk to each other:
- `fleet-telemetry` receives mTLS Protobuf streams from your vehicle and publishes them to message backends (ZeroMQ, MQTT, Kafka, etc.).
- TeslaMate expects Tesla's **REST API** (`/api/1/vehicles`, `/vehicle_data`), **OAuth token endpoint** (`/oauth2/v3/token`), and **legacy Streaming WebSocket** (`/streaming/`).

This bridge sits between them: it subscribes to your DigitalOcean `fleet-telemetry` ZeroMQ `PUB` socket over Tailscale, caches and persists vehicle state per VIN, and emulates all three interfaces TeslaMate expects on port `:4460`.

## Usage with TeslaMate

Point TeslaMate's API, Auth, and Streaming WebSocket environment variables at this bridge:

```env
TESLA_API_HOST=http://<bridge-host>:4460
TESLA_AUTH_HOST=http://<bridge-host>:4460
TESLA_AUTH_PATH=/oauth2/v3
TESLA_WSS_HOST=ws://<bridge-host>:4460
TESLA_WSS_USE_VIN=true
```

For TeslaMate's one-time **Sign In** screen, no real Tesla Owner API token is needed — fetch a local dummy JWT directly from the bridge and paste both values into TeslaMate:

```bash
curl -s http://<bridge-host>:4460/token | jq
```

TeslaMate will validate the JWT locally and auto-refresh against `POST /oauth2/v3/token` indefinitely without ever calling Tesla's cloud API.

## Architecture

```text
Tesla Vehicle
   │  (mTLS / Protobuf)
   ▼
teslamotors/fleet-telemetry (DigitalOcean droplet, ZMQ PUB :5555)
   │  (ZeroMQ over Tailscale MagicDNS: tcp://digi-ocean:5555 — V + connectivity topics)
   ▼
tesla-telemetry-bridge (Kubernetes Pod + Tailscale sidecar, HTTP + WS :4460)
   ├── Disk snapshot cache (/data/state.json on PVC)
   ├── Local OAuth2 / JWT (/oauth2/v3/token, /token)
   ├── Local Tesla REST API (/api/1/vehicles, /api/1/vehicles/{id}/vehicle_data)
   └── Legacy Streaming WebSocket (/streaming/: control:hello, data:subscribe_oauth, data:update)
   │
   ▼
TeslaMate (TESLA_API_HOST, TESLA_AUTH_HOST, TESLA_WSS_HOST -> teslamate-bridge:4460)
```

## Changes & Adaptations Made for TeslaMate Compatibility

To allow an unmodified TeslaMate deployment to run 100% from Fleet Telemetry (no Owner API), this service implements:

1. **Local OAuth2 & Valid JWT Generation (`/oauth2/v3/token`, `/oauth/token`, `/token`):**
   - TeslaMate parses its Access Token as a 3-part base64url JWT (`exp`, `ou_code`, `scp`) on Sign In and periodically refreshes it via `POST /oauth2/v3/token`.
   - The bridge issues valid local JWTs so TeslaMate stays authenticated permanently without custom `client_secret` refresh failures.
2. **Local Tesla REST API Synthesis (`/api/1/vehicles`, `/api/1/vehicles/{id}`, `/api/1/vehicles/{id}/vehicle_data`):**
   - Synthesizes TeslaMate's expected nested JSON (`charge_state`, `climate_state`, `drive_state`, `gui_settings`, `vehicle_config`, `vehicle_state`) purely from cached Fleet Telemetry signals — including charging power/energy, phases, charger voltage/amps, HVAC/temps, doors/windows (`0`/`1` integers), TPMS pressures, firmware/software update version, and car metadata.
   - Assigns a deterministic positive integer `id` / `vehicle_id` hashed from each VIN (FNV-64a) so TeslaMate's PostgreSQL records stay stable across restarts.
3. **Connectivity & Sleep State Machine (`*_connectivity` topic):**
   - Subscribes to `fleet-telemetry`'s `connectivity` (`CONNECTED` / `DISCONNECTED`) events to report `state: "online"` or `"asleep"`.
   - Applies a configurable grace window (`SLEEP_GRACE_PERIOD`, default `90s`, extended 4× if in gear/moving) so brief cellular drops in tunnels/garages don't split drives.
   - Returns HTTP `408 Request Timeout` (`vehicle unavailable`) on `/vehicle_data` while `asleep`, matching Tesla's API so TeslaMate records sleep periods accurately and never wakes the car.
4. **Legacy Streaming WebSocket (`/streaming/`):**
   - Implements Tesla's `control:hello` handshake, `data:subscribe_oauth` / `data:unsubscribe`, periodic ping heartbeats, and `data:update` CSV frames formatted in the exact column order TeslaMate requests (using VIN as `tag` via `TESLA_WSS_USE_VIN=true`).
5. **Stateful Per-VIN Merging & Disk Persistence (`STATE_FILE`):**
   - Fleet Telemetry only emits changed fields (and nothing while asleep). The bridge merges partial batches per VIN in memory and atomically persists snapshots to disk (`STATE_FILE=/data/state.json`) so pod restarts immediately restore known VINs and cached state.
6. **Protobuf + ProtoJSON Decoding & Sign Normalization:**
   - Auto-detects both default binary Protobuf (`transmit_decoded_records: false`) and ProtoJSON (`transmit_decoded_records: true`), handles both typed values and legacy string values across firmware versions, and flips Tesla BMS `PackCurrent` sign (negative = discharge in Fleet Telemetry) into TeslaMate's `power` convention (positive = discharge, negative = regen/charging).
7. **Zero-CGO Static Binary & Resilient Tailscale Startup:**
   - Uses pure-Go ZeroMQ (`github.com/go-zeromq/zmq4`) compiled into a `distroless/static` non-root image, with exponential-backoff ZMQ reconnection while the Tailscale sidecar boots and `/healthz`, `/readyz`, `/status` endpoints for Kubernetes.

## Fleet Telemetry → TeslaMate Field Mapping

### Legacy Streaming WebSocket Columns (`/streaming/`)

| TeslaMate Column | Fleet Telemetry Field(s) | Notes |
|---|---|---|
| `speed` | `VehicleSpeed` | Rounded integer (mph) |
| `odometer` | `Odometer` | Miles (2 decimal places) |
| `soc` | `BatteryLevel` (fallback: `Soc`) | Rounded integer (%) |
| `elevation` | *(empty)* | Not emitted by Fleet Telemetry |
| `est_heading`, `heading` | `GpsHeading` | Rounded integer (degrees) |
| `est_lat`, `est_lng` | `Location` | Decimal degrees (supports `LocationValue` & string format) |
| `power` | `-PackVoltage × PackCurrent / 1000` | kW (positive = discharge, negative = regen/charge); falls back to `-DCChargingPower` / `-ACChargingPower` |
| `shift_state` | `Gear` (`ShiftState`) | `P`, `R`, `N`, `D`, or empty |
| `range` | `RatedRange` (fallback: `IdealBatteryRange`) | Miles |
| `est_range` | `EstBatteryRange` | Miles |

### Additional Fields Mapped to Local REST API (`/api/1/vehicles/{id}/vehicle_data`)

- **Charge State:** `DetailedChargeState`, `ACChargingPower`, `DCChargingPower`, `ACChargingEnergyIn`, `DCChargingEnergyIn`, `ChargerVoltage`, `ChargeAmps`, `ChargerPhases`, `ChargeCurrentRequest`, `ChargeCurrentRequestMax`, `ChargeLimitSoc`, `FastChargerPresent`, `FastChargerType`, `TimeToFullCharge`, `ChargePortDoorOpen`, `ChargePortLatch`, `BatteryHeaterOn`, `IdealBatteryRange`
- **Climate State:** `InsideTemp`, `OutsideTemp`, `HvacPower`, `HvacLeftTemperatureRequest`, `HvacRightTemperatureRequest`, `PreconditioningEnabled`
- **Vehicle State & Config:** `Locked`, `SentryMode`, `DoorState`, `FdWindow`, `FpWindow`, `RdWindow`, `RpWindow`, `TpmsPressureFl/Fr/Rl/Rr`, `VehicleName`, `Version`, `SoftwareUpdateVersion`, `CarType`, `Trim`, `ExteriorColor`, `WheelType`

## Configuration (Environment Variables)

| Variable | Default | Description |
|---|---|---|
| `ZMQ_ENDPOINT` | `tcp://digi-ocean:5555` | Upstream `fleet-telemetry` ZeroMQ `PUB` endpoint |
| `ZMQ_TOPIC` | `""` (all topics) | Optional ZMQ topic prefix filter (`V`/`*_V` and `connectivity`/`*_connectivity` are decoded) |
| `ZMQ_RECONNECT_MIN` | `2s` | Minimum reconnect backoff delay |
| `ZMQ_RECONNECT_MAX` | `30s` | Maximum reconnect backoff delay |
| `LISTEN_ADDR` | `:4460` | HTTP/WebSocket listen address |
| `AUTH_TOKEN` | `""` (disabled) | Optional bearer token checked against TeslaMate's `data:subscribe_oauth` `token` |
| `WS_CONNECTION_TIMEOUT` | `30` | Timeout value (seconds) advertised in `control:hello` |
| `WS_HEARTBEAT_INTERVAL` | `15s` | Interval for WebSocket ping keepalives (`0s` to disable) |
| `MIN_EMIT_INTERVAL` | `0s` | Optional minimum interval between emitted `data:update` frames per VIN |
| `INVERT_PACK_CURRENT` | `false` | Set `true` if `PackCurrent` sign is inverted for your vehicle |
| `STATE_FILE` | `""` (in-memory) | Optional path (e.g. `/data/state.json`) to persist per-VIN snapshots across restarts |
| `SLEEP_GRACE_PERIOD` | `90s` | Grace period after `DISCONNECTED` connectivity event before reporting `asleep` |
| `SEED_VINS` | `""` | Optional comma-separated VIN(s) to pre-populate before first telemetry arrives |
| `LOG_LEVEL` | `info` | Log verbosity (`debug`, `info`, `warn`, `error`) |

## HTTP Endpoints

- `GET /` — Built-in auto-refreshing HTML status dashboard (ZMQ status, metrics, live & cached vehicle telemetry even while asleep, and expandable raw JSON inspector)
- `GET /debug/state` — Full JSON bridge status + cached per-VIN snapshots (works even while the car is asleep)
- `GET /metrics` — Prometheus exposition metrics (`tesla_bridge_zmq_connected`, `tesla_bridge_messages_received_total`, `tesla_bridge_vehicle_online`, etc.)
- `GET /status` — Lightweight JSON diagnostics (uptime, ZMQ connection state, message/error counts, active subscribers, tracked VINs & online/asleep state)
- `GET /healthz` — Liveness probe (returns `200 OK`)
- `GET /readyz` — Readiness probe (returns `200 OK` when ZMQ is connected, `503 Service Unavailable` when disconnected)
- `ws://<host>:4460/streaming/` — TeslaMate legacy WebSocket streaming endpoint (`TESLA_WSS_HOST`)
- `POST /oauth2/v3/token` (and `POST /oauth/token`) — Local OAuth token endpoint (`TESLA_AUTH_HOST` + `TESLA_AUTH_PATH=/oauth2/v3`)
- `GET /token` — Returns a ready-to-paste local JWT & refresh token for TeslaMate's initial Sign In screen
- `GET /api/1/products`, `GET /api/1/vehicles`, `GET /api/1/vehicles/{id}`, `GET /api/1/vehicles/{id}/vehicle_data` — Local Tesla REST API (`TESLA_API_HOST`) synthesized from cached Fleet Telemetry + connectivity state

## Quick Start with `Makefile`

All common development, testing, and Docker build/push commands are wrapped in the [Makefile](./Makefile). Run `make` (or `make help`) to see every target:

```bash
cd /home/alex/code/git/go/tesla-telemetry-bridge
make help
```

Common overrides (defaults shown):

```bash
make run ZMQ_ENDPOINT=tcp://digi-ocean:5555 LOG_LEVEL=debug
make docker-build IMAGE_TAG=v0.3.0
make docker-push IMAGE_TAG=v0.3.0
```

## Local Development & Testing

```bash
cd /home/alex/code/git/go/tesla-telemetry-bridge

# Run unit and end-to-end ZMQ -> WebSocket & REST API tests (with race detector)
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

# Build for the current host architecture (defaults to IMAGE_TAG=v0.3.0)
make docker-build

# Or specify a new tag
make docker-build IMAGE_TAG=v0.3.0
```

> **Building & pushing for Multi-Arch (e.g. `linux/amd64,linux/arm64`):**
> ```bash
> docker login
> make docker-buildx-push IMAGE_TAG=v0.3.0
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
make docker-push IMAGE_TAG=v0.3.0
```

Once pushed, the image will be available at:
https://hub.docker.com/r/88lexd/tesla-telemetry-bridge

### 4. Deploy via Helm / Argo CD

Update `bridge.image.tag` in `/home/alex/code/git/website-astro/infra/charts/teslamate/values.yaml` whenever you publish a new version tag, then follow the deployment instructions in `/home/alex/code/git/website-astro/infra/charts/teslamate/README.md`.

## Recommended `fleet-telemetry` Configuration on DigitalOcean

Ensure your `fleet-telemetry` server on `digi-ocean` dispatches both `V` and `connectivity` records to ZMQ on port `5555` (listening on its Tailscale interface or `0.0.0.0:5555` firewalled to Tailscale only):

```json
{
  "records": {
    "V": ["zmq"],
    "connectivity": ["zmq"]
  },
  "zmq": {
    "addr": "tcp://0.0.0.0:5555"
  }
}
```

Use `/home/alex/code/git/python/tesla` (`DEFAULT_TELEMETRY_FIELDS`) to push the full 53-field TeslaMate preset to your vehicle.
