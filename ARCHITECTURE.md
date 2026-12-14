# Architecture: Cloud Video Storage & Streaming Platform

This document explains the current source-level architecture of the repository. It distinguishes the implemented local system from features that appeared in the explanatory walkthrough but are not present in the published code.

## 1. System boundaries

The platform has two main trust boundaries:

1. **Tenant boundary:** a tenant's backend uses the SDK and keeps its API secret. The browser receives a signed upload URL and, after the upload is claimed, a separate upload-session token. The API secret must never be placed in browser code.
2. **Storage boundary:** the Gateway, processing worker and maintenance service communicate with storage nodes using an internal token. Browser clients send upload and playback requests to the Gateway, not directly to storage nodes.

The project owns its storage layer. It uses local filesystem-backed storage-node processes with an S3-like object-storage design; it does not currently use AWS S3 or implement an edge CDN.

## 2. Component map

```mermaid
flowchart TB
    subgraph Tenant[ Tenant application ]
        Browser[Teacher browser]
        Aman[Aman's Node / Express backend]
        SDK[SDK: createSignature / createUploadUrl]
        Aman --> SDK
        Browser -->|asks tenant backend for permission| Aman
        SDK -->|returns signed URL| Aman
    end

    Browser -->|START and chunk requests| Gateway
    Dashboard[React dashboard] -->|/api requests via Vite proxy| Gateway
    Student[HLS player: hls.js or native HLS] -->|/play requests| Gateway

    subgraph Core[Platform services]
        Gateway[Gateway: Express]
        Mongo[(MongoDB: Account, ApiKey, Video, Blob)]
        Redis[(Redis: heartbeat keys, dead-node set, check de-duplication)]
        Kafka[(Kafka: video.uploaded, blob.check)]
        Worker[Processing worker: FFprobe + FFmpeg + HLS]
        Maintenance[Maintenance: monitor + scrubber + repair consumer]
    end

    subgraph Storage[Storage cluster: three logical zones]
        A1[A1 :7001]
        A2[A2 :7002]
        A3[A3 :7003]
        B1[B1 :7004]
        B2[B2 :7005]
        B3[B3 :7006]
        C1[C1 :7007]
        C2[C2 :7008]
        C3[C3 :7009]
    end

    Gateway <--> Mongo
    Gateway <--> Redis
    Gateway <--> Kafka
    Gateway <--> Storage
    Kafka -->|video.uploaded| Worker
    Worker <--> Mongo
    Worker <--> Redis
    Worker <--> Storage
    Maintenance <--> Mongo
    Maintenance <--> Redis
    Maintenance <--> Kafka
    Maintenance <--> Storage
```

### Repository-to-component mapping

| Component | Code location | Responsibility |
|---|---|---|
| Tenant demo backend | `aman-demo/` | Example server-side signing flow and browser demo |
| SDK | `sdk/index.js` | Canonical parameter signing with HMAC-SHA256; upload URL and public ID creation |
| Gateway | `gateway/` | Account APIs, API-key verification, upload lifecycle, storage orchestration and playback |
| Dashboard | `dashboard/` | Tenant account UI, API-key UI, video list and HLS player |
| Storage nodes | `storage-node/` | Internal HTTP storage endpoints, atomic disk writes and heartbeat publishing |
| Processing worker | `processing-worker/` | Reads originals, probes and transcodes videos, creates HLS files, stores parts and marks videos ready |
| Maintenance | `maintenance/` | Node monitoring, periodic scrubbing and repair consumer |
| Shared modules | `shared/` | Mongo schemas, node topology, placement, quorum helper, part construction and erasure coding |

## 3. Upload authorization and session flow

```mermaid
sequenceDiagram
    participant U as Browser
    participant A as Tenant backend
    participant S as SDK
    participant G as Gateway
    participant M as MongoDB

    U->>A: Request permission for a file
    A->>S: cloud, apiKey, apiSecret, publicId, maxBytes, expiry
    S-->>A: HMAC-SHA256 signed upload URL
    A-->>U: Signed URL (API secret is not returned)
    U->>G: POST /uploads/start with signed URL parameters and totalSize
    G->>M: Find API key and check active status / role
    G->>G: Recompute and compare HMAC signature; validate expiry and max_bytes
    G->>M: Insert unique (cloudName, publicId) video record
    M-->>G: Insert succeeds or duplicate-key error
    G-->>U: Upload token, chunk size and chunk count
    Note over G,M: Gateway stores SHA-256 hash of the upload token, not the raw token.
```

Implementation notes:

- The SDK canonicalizes parameters and signs them with HMAC-SHA256.
- The Gateway verifies signature, expiry, cloud name, API-key status and key role before accepting an upload start.
- API secrets are encrypted with AES-256-GCM using the Gateway's 32-byte hex `MASTER_KEY`; account passwords are salted and hashed with scrypt.
- The upload session is claimed with a unique MongoDB index on `{ cloudName, publicId }`. A duplicate start returns HTTP 409.
- The Gateway creates a random session token and stores only its SHA-256 hash. Subsequent chunk/status/complete calls must present the token.
- The signed URL's expiry is validated at upload start. The session token is a separate credential used for subsequent upload requests; do not describe it as the same value as the signed URL.

## 4. Chunk upload and replicated ingress

The current upload route uses `CHUNK_SIZE_MB` (default 10 MB) and records each received chunk in the `Video` record. Chunk indices in the code are zero-based.

```mermaid
sequenceDiagram
    participant U as Browser
    participant G as Gateway
    participant M as MongoDB
    participant N1 as Zone A node
    participant N2 as Zone B node
    participant N3 as Zone C node

    U->>G: PUT chunk + X-Upload-Token + X-Checksum-SHA256
    G->>M: Verify upload session and check duplicate / expected chunk size
    G->>N1: Stream chunk
    G->>N2: Stream chunk
    G->>N3: Stream chunk
    N1-->>G: Durable write acknowledgement
    N2-->>G: Durable write acknowledgement
    G->>M: Record confirmed node locations and chunk metadata
    G-->>U: received after 2-of-3 quorum
    Note over G,N3: A late or failed replica is tracked and can trigger blob.check repair work.
```

Storage-node write sequence:

1. Stream request bytes into a uniquely named temporary file.
2. Count bytes and calculate SHA-256 during the stream.
3. Verify `Content-Length` and the expected checksum.
4. Call `fsync` on the temporary file.
5. Rename the temporary file to its final storage path.
6. Return a successful write response.

The shared settings define `WRITE_QUORUM = 2`. The Gateway selects one target node from each logical zone using a power-of-two-choices heuristic inside each zone and acknowledges after two successful writes. It records confirmed locations in MongoDB and schedules a check if a replica fails or is late.

## 5. Upload resume and completion

- `GET /uploads/:cloud/:publicId` returns the video status, received chunk indices and missing chunk indices.
- A retry for an already-received chunk with the same checksum is treated as already received; a conflicting checksum is rejected.
- An interrupted temporary write is not treated as a completed chunk. The browser can ask for the recorded state and resend only missing chunks.
- `POST /uploads/:cloud/:publicId/complete` rejects completion while chunks are missing.
- Once all chunk records exist, the Gateway changes the video status to `UPLOADED` and publishes `video.uploaded` to Kafka.
- The cleanup job removes stale `UPLOADING` sessions after the configured idle timeout (75 minutes by default) and deletes their stored chunks and metadata.

## 6. Kafka and asynchronous work

The Gateway creates these topics:

| Topic | Producer | Consumer | Purpose |
|---|---|---|---|
| `video.uploaded` | Gateway | Processing worker group (`processing-workers`) | Start processing a fully uploaded video |
| `blob.check` | Gateway / processing worker / maintenance monitor and scrubber | Maintenance repair group (`repair-workers`) | Verify a blob and repair missing or corrupt copies/pieces |

The processing worker sends Kafka heartbeats while processing a message. The current local setup runs one worker process by default (`WORKER_ID=worker-1`). Kafka consumer groups allow additional instances to share partitions, but a second worker must actually be deployed for another worker to take over during a crash.

The maintenance service combines monitoring, scrubbing and a `blob.check` consumer. Redis de-duplicates checks for the same blob for a short TTL so repeated read failures do not flood Kafka.

## 7. Video processing and HLS generation

```mermaid
flowchart TD
    Event[video.uploaded event] --> Claim[Claim video: UPLOADED / PROCESSING]
    Claim --> Download[Read and verify original chunks from healthy replicas]
    Download --> Probe[FFprobe: inspect dimensions, FPS, duration, codecs and audio]
    Probe --> Plan[Choose rendition ladder up to source resolution]
    Plan --> Encode[FFmpeg: encode renditions and HLS segments]
    Encode --> Part[Group segments into configurable parts]
    Part --> Store[Store each part using replica or EC scheme]
    Store --> Playlist[Store variant playlists and thumbnail]
    Playlist --> Master[Write master playlist last]
    Master --> Ready[Update MongoDB status to READY]
    Ready --> Cleanup[Delete original upload chunks]
```

The code's rendition ladder is 360p, 720p and 1080p, filtered so the worker does not generate a rendition above the source height. It measures segment sizes and durations to populate HLS bandwidth metadata. The master playlist is stored after the variant playlists, and the video record is then updated to `READY`.

### Segment grouping configuration

`shared/settings.js` currently sets `SEGMENTS_PER_PART = 3` for the demo. The value is configurable in source. The earlier architecture walkthrough's segment ranges are illustrative; use the checked-in setting as the description of the current code.

## 8. Storage schemes

### 8.1 Three-copy replication

The following objects use replicated storage in the current code:

- Uploaded source chunks.
- Small files such as HLS playlists and thumbnails.
- HLS parts when `PART_SCHEME=replica` is selected.

The target selection prefers one node per logical zone. A write is accepted at the 2-of-3 quorum, while follow-up checks can restore a missing copy. MongoDB records only verified/confirmed replica locations.

### 8.2 5+4 erasure coding

When `PART_SCHEME=ec` (the processing worker's default), an HLS part is transformed into:

- 5 equal-length data pieces (`D1`–`D5` conceptually).
- 4 parity pieces (`P1`–`P4`).

The part builder groups segments at segment boundaries, pads data pieces to equal length, and computes parity using the implementation in `shared/erasure.js` (GF(256), Cauchy-style weights). The nine pieces are assigned across Zones A, B and C. Any five distinct valid pieces of the same part are sufficient to reconstruct the five data pieces.

A key distinction: **the five-of-nine property is a statement about distinct erasure pieces, not automatically about arbitrary physical node failures.** If more than one piece is placed on the same physical node, losing that node removes more than one piece. Placement and repair must preserve the desired node-level failure margin.

## 9. Playback and degraded reads

```mermaid
sequenceDiagram
    participant P as Player
    participant G as Gateway
    participant M as MongoDB
    participant N as Storage node(s)

    P->>G: GET /play/:cloud/:publicId/master.m3u8
    G->>M: Resolve playlist Blob metadata
    G->>N: Read a healthy replicated playlist copy
    N-->>G: Playlist bytes
    G-->>P: master.m3u8
    P->>G: GET /play/:cloud/:publicId/:quality/segN.ts
    G->>M: Resolve segment part, piece index, offset and length
    G->>N: Range-read bytes from the segment's data piece
    N-->>G: Segment bytes
    G-->>P: MPEG-TS segment
```

Normal erasure-coded segment reads fetch only the byte range corresponding to the segment from its data piece. The Gateway verifies the segment SHA-256 before returning it.

If that data piece is missing, unavailable or corrupt:

1. The Gateway requests a `blob.check` job for background repair.
2. It reads the same byte range from available surviving pieces.
3. It requires at least `EC_DATA` (five) pieces.
4. It decodes the range and extracts the requested data piece.
5. It verifies the reconstructed segment against the stored segment checksum.
6. It returns the segment if verification succeeds.

The current playback implementation routes reads through the Gateway and storage cluster. **There is no edge cache/CDN implementation in the repository.** Redis is used for heartbeats, dead-node state and check de-duplication; the current playback path resolves blob metadata from MongoDB rather than a Redis blob-location cache.

## 10. Monitoring, repair and scrubbing

### Heartbeats and failure detection

- Each storage node refreshes `node:<nodeId>` in Redis every 3 seconds.
- The heartbeat key has a 10-second TTL.
- The maintenance monitor checks heartbeat keys every 3 seconds.
- A configurable grace period (30 seconds by default in the source) is applied before a node is declared dead.
- Once dead, the monitor records the node in Redis and queues checks for blobs whose replica or erasure piece metadata references that node.

### Repair worker

The same `checkBlob` path handles both missing data and bit rot:

- **Replicated blob:** read available copies, verify the whole-object SHA-256, and restore a missing zone copy from a healthy source.
- **Erasure-coded part:** verify each piece checksum, reconstruct each missing/corrupt piece from five healthy pieces, verify the reconstructed checksum, and write the result to a replacement node.

The repair code prefers a replacement in the original zone. The placement policy should be reviewed for node anti-affinity: a same-zone replacement must not silently put multiple EC pieces on one physical node if the design requirement is to tolerate arbitrary node losses.

### Scrubber

The scrubber selects blobs that have not been checked recently (oldest first) and submits `blob.check` work. It checks one blob at a time and includes a pause between repair jobs so background maintenance does not monopolize storage I/O. The defaults are demonstration settings and should be lengthened/tuned for a real deployment.

## 11. Security model

| Control | Where it is enforced |
|---|---|
| HMAC-SHA256 upload permission | SDK signs; Gateway recomputes and verifies |
| URL expiration | Gateway checks the signed `expires` parameter at upload start |
| API-key status and role | Gateway checks the key record before authorizing an upload start |
| API-secret encryption at rest | AES-256-GCM using `MASTER_KEY` |
| Account password storage | Salted scrypt hash |
| Upload-session authorization | Random token returned after START; SHA-256 hash stored in MongoDB and checked on later upload calls |
| Internal storage access | Storage-node `/pieces` routes require `x-internal-token` |
| Data integrity | SHA-256 on incoming chunks, stored files and erasure pieces |
| Safe file paths | Storage node validates path components before resolving disk paths |

Revoking an API key changes its status to `revoked`; the signature-validation path rejects that key for new upload-start authorization. The current upload routes use the separate upload-session token for subsequent chunks. If immediate revocation of already-started sessions is required, explicitly invalidate active sessions as part of the revocation workflow.

## 12. Current implementation boundaries to state honestly

- The nine nodes are separate local processes on one development host. Three logical zones do not yet provide physical building/region isolation.
- The local topology is configured in `shared/nodes.json` with ports 7001–7009.
- The current worker setup starts one processing-worker process; multi-worker failover requires additional live consumer instances and process supervision.
- No CDN or edge cache is implemented.
- Playback routes are public in the current code; private playback requires an authorization layer.
- The walkthrough includes a tenant webhook at video-ready time. The current published processing-worker code reviewed for this document updates the MongoDB record to `READY` and deletes original chunks, but does not show an outbound webhook sender. Confirm/add that code before advertising webhook delivery as implemented.
- Redis is used for node heartbeat state and repair-request de-duplication; the current playback path uses MongoDB for blob metadata lookup.
- `npm test` is not yet a unified test suite; the package-level test scripts are placeholders. Use the manual scripts and add automated tests for failure and recovery cases.

## 13. Recommended next engineering improvements

1. Add automated unit tests for HMAC verification, chunk state transitions, quorum handling, Reed–Solomon encode/decode and checksum failures.
2. Add integration tests that kill a storage node during upload and playback, then verify degraded reads and repair.
3. Enforce EC piece anti-affinity per physical node and test multiple simultaneous node failures against placement metadata.
4. Add a transactional outbox or equivalent reliable event-publication strategy for MongoDB state changes followed by Kafka events.
5. Make upload-session revocation/expiry explicit, including what happens to sessions already started when an API key is revoked.
6. Add webhook delivery only if needed, with request signing, retry policy and idempotency.
7. Add a Docker Compose development environment for MongoDB, Redis, Kafka and the application processes.
8. Deploy storage zones on independent hosts before making physical-zone durability claims.
9. Add authenticated playback for private content, quotas, rate limits, audit logs and operational metrics.
