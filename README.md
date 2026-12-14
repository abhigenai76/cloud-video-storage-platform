# Cloud Video Storage & Streaming Platform

A multi-tenant video storage and streaming platform built around a custom nine-node storage cluster. It combines chunked uploads, replicated writes, Reed–Solomon erasure coding, asynchronous FFmpeg processing, HLS playback, node monitoring, and background repair/scrubbing.

> **Project scope:** This repository implements its own storage nodes and Gateway; it is not an AWS S3 client or a production CDN. The nine nodes are configured as three logical zones and run locally for development. See [ARCHITECTURE.md](ARCHITECTURE.md) for the component map, data flows, failure handling, and current implementation boundaries.

## Highlights

- **Tenant-oriented API access:** accounts, API keys, roles (`admin`, `upload`, `read`), key revocation, encrypted API secrets, and HMAC-SHA256 signed upload permissions.
- **Chunked, resumable uploads:** a unique upload claim, a per-upload token whose hash is stored in MongoDB, chunk checksums, upload-status lookup, and missing-chunk reporting.
- **Replicated ingress storage:** each incoming chunk is sent through the Gateway to storage nodes in the three zones. The Gateway acknowledges after the configured 2-of-3 write quorum is reached.
- **Safer node writes:** storage nodes write to a temporary file, validate byte count and SHA-256, `fsync` the file, and rename it to its final path.
- **Asynchronous processing:** Kafka separates upload completion from video processing. The worker probes the source with FFprobe and uses FFmpeg to create renditions that do not exceed the source resolution.
- **HLS output:** variant playlists, a master playlist, and MPEG-TS segments are generated for browser playback through `hls.js` (with native HLS support where available).
- **5+4 erasure coding:** grouped HLS segments can be stored as five data pieces plus four parity pieces using a Reed–Solomon-style implementation over GF(256). Any five valid pieces of a part are sufficient to reconstruct that part.
- **Degraded reads:** if a segment's data piece is unavailable, the Gateway reads the corresponding byte range from five surviving pieces, reconstructs the required data, and verifies the segment checksum.
- **Monitoring and repair:** Redis heartbeats feed node monitoring; the maintenance service checks replicated files and erasure-coded pieces, repairs missing/corrupt data, and performs periodic scrubbing.

## Architecture at a glance

```mermaid
flowchart LR
    Teacher[Teacher / Browser] -->|requests upload permission| Aman[Aman's backend]
    Aman --> SDK[Our SDK: HMAC-SHA256 signing]
    SDK -->|signed upload URL| Teacher
    Teacher -->|START + chunk requests + upload token| GW[Gateway]

    Dashboard[React dashboard] -->|account, key and video APIs| GW
    Student[Student player / hls.js] -->|HLS playlist and segment requests| GW

    GW <--> Mongo[(MongoDB metadata)]
    GW <--> Redis[(Redis heartbeats / node state / repair de-duplication)]
    GW -->|video.uploaded| Kafka[(Kafka)]
    GW -->|replicated chunk writes / reads| Nodes[Nine storage-node processes]

    Kafka -->|video.uploaded| Worker[Processing worker]
    Worker -->|read originals; write HLS files and parts| Nodes
    Worker <--> Mongo
    Worker <--> Redis
    Worker -->|blob.check when needed| Kafka

    Monitor[Maintenance: monitor + scrubber + repair consumer] <--> Redis
    Monitor -->|blob.check| Kafka
    Kafka -->|blob.check| Monitor
    Monitor <--> Mongo
    Monitor -->|verify / reconstruct / repair| Nodes
```

The Gateway is the public entry point for upload and playback requests. Storage nodes accept internal service requests authenticated with a shared internal token; browser clients do not address storage nodes directly. There is **no implemented edge-cache/CDN service** in the current repository.

## Technology stack

| Area | Technology | Responsibility |
|---|---|---|
| Dashboard | React, TypeScript, Vite, Tailwind CSS | Account dashboard, API-key management, video library and player |
| Demo customer app | Node.js, Express | Example tenant backend that uses the SDK to request signed upload permissions |
| Gateway | Node.js, Express | Authentication, signed upload validation, chunk ingress, metadata, playback routing |
| SDK | Node.js crypto | HMAC-SHA256 signing and public-ID generation |
| Metadata | MongoDB, Mongoose | Accounts, API keys, video state and blob placement metadata |
| Coordination | Redis | Storage-node heartbeats, dead-node state and repair-request de-duplication |
| Event processing | Apache Kafka, KafkaJS | `video.uploaded` and `blob.check` work queues |
| Video processing | FFmpeg, FFprobe | Source inspection, renditions, thumbnails and HLS generation |
| Storage | Node.js, filesystem | Nine HTTP storage-node processes across three logical zones |
| Integrity | SHA-256 | Chunk, file and erasure-piece verification |

## Repository layout

```text
cloud-video-storage-platform/
├── aman-demo/          # Example tenant backend and browser demo
├── dashboard/          # React + TypeScript dashboard and HLS player
├── gateway/            # Accounts, signed uploads, chunk APIs and playback APIs
├── maintenance/        # Node monitor, scrubber and repair consumer
├── processing-worker/  # FFprobe/FFmpeg processing and HLS generation
├── sdk/                # Tenant-side signing SDK
├── shared/             # Models, node topology, placement and erasure coding
├── storage-node/       # Storage-node HTTP service and nine-node launcher
├── .gitignore
├── README.md
└── ARCHITECTURE.md
```

## Local development

The repository is organized as separate Node.js applications rather than a single root-level npm workspace. Run each service from its own directory.

### Prerequisites

- A current Node.js release compatible with the package versions in the lockfiles and supporting `--env-file`.
- npm.
- MongoDB.
- Redis.
- Apache Kafka.
- FFmpeg and FFprobe available on `PATH` for the processing worker.

The local topology in `shared/nodes.json` maps the nine storage processes to `localhost:7001` through `localhost:7009`. The dashboard's Vite proxy currently targets the Gateway at `http://localhost:3000`.

### 1. Configure environment files

Create local `.env` files in the service directories below. **Do not commit these files.** The root `.gitignore` excludes `.env` files and storage runtime data.

The variable names below are taken from the current source. Set connection values for your own local MongoDB, Redis and Kafka instances.

| Directory | Required variables | Optional / tuning variables |
|---|---|---|
| `gateway/.env` | `PORT`, `MONGO_URL`, `REDIS_URL`, `KAFKA_BROKER`, `INTERNAL_TOKEN`, `MASTER_KEY` | `CHUNK_SIZE_MB` (default `10`), `UPLOAD_IDLE_MINUTES` (default `75`) |
| `storage-node/.env` | `REDIS_URL`, `INTERNAL_TOKEN` | Node identity, zone, port and data directory are supplied by `start-nodes.js` from `shared/nodes.json` |
| `processing-worker/.env` | `MONGO_URL`, `REDIS_URL`, `KAFKA_BROKER`, `INTERNAL_TOKEN` | `WORKER_ID` (default `worker-1`), `WORK_DIR` (default `./work`), `PART_SCHEME` (default `ec`; supported values include `ec` and `replica`) |
| `maintenance/.env` | `MONGO_URL`, `REDIS_URL`, `KAFKA_BROKER`, `INTERNAL_TOKEN` | `DEAD_AFTER_SECONDS` (default `30`), `SCRUB_EVERY_MINUTES` (default `10`), `SCRUB_INTERVAL_SECONDS` (default `5`), `REPAIR_PAUSE_MS` (default `300`) |
| `aman-demo/.env` | `PORT`, `GATEWAY_URL`, `CLOUD_NAME`, `API_KEY`, `API_SECRET` | Configure the API key and secret generated for the demo tenant |

Notes:

- `MASTER_KEY` must decode from hex to **32 bytes** for the AES-256-GCM API-secret encryption used by the Gateway. Generate a fresh value for your environment and keep it private.
- Use the **same `INTERNAL_TOKEN`** in the Gateway, processing worker, maintenance service and storage nodes.
- `KAFKA_BROKER` is a Kafka broker address in `host:port` form, for example `localhost:9092`.
- The dashboard currently uses a Vite development proxy to `http://localhost:3000`; no dashboard `.env` variable is read by the current Vite config.
- The demo tenant backend keeps `API_SECRET` on the server side. Never put the API secret in browser code.

### 2. Install dependencies

Run `npm install` (or `npm ci`) once in each application directory:

```cmd
cd storage-node
npm install
cd ..\gateway
npm install
cd ..\processing-worker
npm install
cd ..\maintenance
npm install
cd ..\dashboard
npm install
cd ..\aman-demo
npm install
```

### 3. Start the services

Start MongoDB, Redis and Kafka first. Then open separate terminals and run each process from its directory:

| Terminal | Directory | Command | Purpose |
|---|---|---|---|
| 1 | `storage-node` | `npm run nodes` | Starts all nine storage-node processes |
| 2 | `gateway` | `npm run dev` | Starts the Gateway (configure `PORT=3000` for the dashboard proxy) |
| 3 | `processing-worker` | `npm run dev` | Consumes `video.uploaded` jobs |
| 4 | `maintenance` | `npm run dev` | Runs monitoring, scrubbing and repair consumption |
| 5 | `dashboard` | `npm run dev` | Starts the Vite dashboard (port `5173`) |
| 6 | `aman-demo` | `npm run dev` | Starts the example tenant application on its configured `PORT` |

The storage-node launcher reads `shared/nodes.json` and starts nodes A1–A3, B1–B3 and C1–C3 as separate local processes.

### 4. Demo flow

1. Open the dashboard and create or log in to a tenant account.
2. Create an API key with the required upload role and copy the secret at creation time.
3. Put the tenant cloud name, API key, API secret and Gateway URL in `aman-demo/.env`.
4. Open the Aman demo application and use its upload page.
5. The Aman backend uses the SDK to create a signed upload URL. The browser uses that URL to start an upload with the Gateway, then uploads chunks with the session token.
6. The Gateway records verified chunks and publishes `video.uploaded` when all chunks are present.
7. The processing worker generates renditions and HLS files, then transitions the video record to `READY`.
8. Play the resulting HLS URL through the dashboard/player or demo playback page.

The demo tenant code is an integration example; its source includes a comment indicating that a real tenant application must authenticate its own end user before issuing upload permission.

## Configuration and implementation notes

- `shared/settings.js` is the common place for zone count, write quorum, erasure parameters and segment grouping. The current source sets `WRITE_QUORUM = 2`, `EC_DATA = 5`, `EC_PARITY = 4`, and `SEGMENTS_PER_PART = 3` for the demo.
- `PART_SCHEME` defaults to `ec` in the processing worker; the storage module also supports replicated parts for comparison/demo purposes.
- The actual Kafka topics created by the Gateway are `video.uploaded` and `blob.check`.
- The heartbeat publisher refreshes a node key every 3 seconds with a 10-second Redis TTL. The maintenance monitor uses a configurable grace period before declaring a node dead.
- The scrubber is intentionally configured with short demo intervals by default. Tune these values for a real deployment.

## Current scope and limitations

This repository is a local, demonstrable implementation of distributed-storage concepts. It should not be presented as a production cloud storage service without further deployment and hardening.

- **Single-host topology:** the nine logical storage nodes use localhost ports and local directories. They demonstrate node-level behavior, but they are not physically isolated buildings or independent machines.
- **Worker deployment:** the code uses a Kafka consumer group and heartbeats during processing. The current local setup starts one processing-worker process; automatic failover to another worker requires another healthy consumer instance and operational supervision.
- **No edge cache/CDN:** playback requests are handled through the Gateway and storage cluster. Edge caching is not implemented in this repository.
- **Playback access:** the current playback route is designed for public HLS playback. Add signed playback authorization if private videos are required.
- **Webhook status:** the walkthrough describes notifying the tenant when a video becomes ready. In the published worker source reviewed for this README, the worker updates MongoDB to `READY`; an outbound Aman webhook sender was not found. Do not advertise webhook delivery as implemented unless that sender exists in your current local source.
- **Repair placement:** repair prefers a replacement node in the piece's original zone. Review node anti-affinity when multiple erasure pieces could land on the same physical node; the 5+4 guarantee assumes the surviving set contains at least five distinct valid pieces.
- **Tests:** the repository contains manual test scripts in service folders. The current package-level `test` scripts are placeholders rather than a unified automated test suite.

## Security checklist before sharing or deploying

- Keep every `.env`, master key, internal token, API secret, database credential and private certificate out of Git.
- Rotate any credential that has ever been committed or exposed.
- Use separate, high-entropy `INTERNAL_TOKEN` and `MASTER_KEY` values outside development.
- Restrict storage-node ports to trusted internal services; do not expose them directly to browsers or the public internet.
- Add rate limits, storage quotas, upload concurrency limits and monitoring before public deployment.
- Add signed playback access if videos must be private.
- Run security review and failure-injection tests before describing the system as production-ready.

## Documentation

- [Architecture and data flows](ARCHITECTURE.md)
- [Gateway source](gateway/)
- [Processing worker](processing-worker/)
- [Storage nodes](storage-node/)
- [Maintenance, repair and scrubber](maintenance/)
- [Shared placement and erasure coding](shared/)

## Author

**GitHub:** [@abhigenai76](https://github.com/abhigenai76)

**Repository:** [cloud-video-storage-platform](https://github.com/abhigenai76/cloud-video-storage-platform)
