// End-to-end test of Modules 7–10.
// Run with: MongoDB, Redis, Kafka, 9 storage nodes, gateway, processing worker, maintenance.
// First create sample.mp4 (see the instructions), then:   node test-cluster.js
import fs from 'node:fs';
import crypto from 'node:crypto';
import mongoose from 'mongoose';
import { createUploadUrl } from '../sdk/index.js';
import { defineModels } from '../shared/models.js';

const GATEWAY = 'http://localhost:3000';
const check = (name, ok, details = '') => console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}  ${details}`);
const sha256 = (bytes) => crypto.createHash('sha256').update(bytes).digest('hex');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const post = (path, body, token) => fetch(`${GATEWAY}${path}`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json', ...(token && { Authorization: `Bearer ${token}` }) },
  body: JSON.stringify(body),
});

await mongoose.connect(process.env.MONGO_URL || 'mongodb://localhost:27017/ourcloud');
const { Blob } = defineModels(mongoose);

// ---------- Upload sample.mp4 ----------
const file = fs.readFileSync('sample.mp4');
const cloud = 'test-' + crypto.randomBytes(3).toString('hex');
const { token } = await (await post('/accounts/signup',
  { email: `${cloud}@example.com`, password: 'password123', cloudName: cloud })).json();
const uploader = await (await post('/keys', { role: 'upload' }, token)).json();
const publicId = 'vid_' + crypto.randomBytes(4).toString('hex');
const startUrl = createUploadUrl({
  gatewayUrl: GATEWAY, cloudName: cloud, apiKey: uploader.apiKey, apiSecret: uploader.apiSecret,
  publicId, maxBytes: file.length,
});
const session = await (await post(startUrl.replace(GATEWAY, ''), { totalSize: file.length })).json();
const auth = { 'X-Upload-Token': session.uploadToken };

for (let n = 0; n < session.totalChunks; n++) {
  const body = file.subarray(n * session.chunkSize, (n + 1) * session.chunkSize);
  for (let n = 0; n < session.totalChunks; n++) {
  const body = file.subarray(n * session.chunkSize, (n + 1) * session.chunkSize);
  const putRes = await fetch(`${GATEWAY}/uploads/${cloud}/${publicId}/chunks/${n}`, {
    method: 'PUT', body, headers: { ...auth, 'X-Checksum-SHA256': sha256(body) },
  });
  console.log('PUT chunk status:', putRes.status, await putRes.text());
}

  await fetch(`${GATEWAY}/uploads/${cloud}/${publicId}/chunks/${n}`, {
    method: 'PUT', body, headers: { ...auth, 'X-Checksum-SHA256': sha256(body) },
  });
}

// Module 8: each chunk has copies in 3 different zones
await sleep(500);
const chunk = await Blob.findOne({ key: `${cloud}/${publicId}/chunk_0` }).lean();
const zones = new Set(chunk.nodes.map((id) => id[0]));
check('1. Chunk stored in 3 zones', chunk.nodes.length === 3 && zones.size === 3, chunk.nodes.join(', '));

await fetch(`${GATEWAY}/uploads/${cloud}/${publicId}/complete`, { method: 'POST', headers: auth });

// ---------- Wait for processing ----------
let status;
for (let i = 0; i < 180; i++) {
  status = await (await fetch(`${GATEWAY}/uploads/${cloud}/${publicId}`, { headers: auth })).json();
  if (status.status === 'READY' || status.status === 'FAILED') break;
  await sleep(1000);
}
check('2. Video READY', status.status === 'READY', status.error || status.renditions.join(', '));

// Module 10: parts are erasure coded over 9 different nodes
const part = await Blob.findOne({ key: `${cloud}/${publicId}/hls/720p/part_0` }).lean();
check('3. Part is erasure coded on 9 nodes', part.scheme === 'ec' && new Set(part.pieces.map((p) => p.node)).size === 9,
  part.pieces.map((p) => `p${p.index}:${p.node}`).join(' '));
check('4. Each segment lives inside ONE data piece', part.segments.every((s) => s.piece < 5 && s.offset + s.length <= part.pieceSize));

const playlist = await Blob.findOne({ key: `${cloud}/${publicId}/hls/master.m3u8` }).lean();
check('5. Master playlist has 3 copies', playlist.nodes.length === 3, playlist.nodes.join(', '));

const chunksLeft = await Blob.countDocuments({ cloudName: cloud, publicId, kind: 'chunk' });
check('6. Original chunks deleted', chunksLeft === 0);

// ---------- Module 7: public playback, like a player would do it ----------
const base = `${GATEWAY}/play/${cloud}/${publicId}`;
let res = await fetch(`${base}/master.m3u8`);
const master = await res.text();
check('7. Master playlist via /play (no key needed)', res.status === 200 && master.includes('#EXT-X-STREAM-INF'));
check('8. CORS + cache headers on playlists', res.headers.get('access-control-allow-origin') === '*'
  && res.headers.get('cache-control').includes('max-age=60'));

for (const quality of status.renditions) {
  const list = await (await fetch(`${base}/${quality}/index.m3u8`)).text();
  const segs = list.split('\n').filter((l) => l.endsWith('.ts'));
  let okCount = 0;
  for (const s of segs) {
    const r = await fetch(`${base}/${quality}/${s}`);
    const bytes = Buffer.from(await r.arrayBuffer());
    if (r.status === 200 && bytes[0] === 0x47) okCount++;      // every MPEG-TS packet starts with 0x47
  }
  check(`9. All ${quality} segments playable`, okCount === segs.length, `${okCount}/${segs.length}`);
}

res = await fetch(`${base}/720p/seg0.ts`);
check('10. Segments cached for a year', res.headers.get('cache-control').includes('immutable'));

res = await fetch(`${base}/../../etc/passwd`);
check('11. Unknown file names rejected', res.status === 404, `status ${res.status}`);

console.log(`\nWatch it: http://localhost:4000/watch.html?cloud=${cloud}&id=${publicId}`);
console.log(`Part to break in the demos: ${cloud}/${publicId}/hls/720p/part_0`);
await mongoose.disconnect();