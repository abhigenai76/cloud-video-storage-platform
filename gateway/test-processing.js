// Run with MongoDB, Kafka, storage node, gateway AND processing worker running.
// First create the test video (see the instructions), then:   node test-processing.js
import fs from 'node:fs';
import crypto from 'node:crypto';
import { createUploadUrl } from '../sdk/index.js';

const GATEWAY = 'http://localhost:3000';
const check = (name, ok, details = '') => console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}  ${details}`);
const sha256 = (bytes) => crypto.createHash('sha256').update(bytes).digest('hex');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const post = (path, body, token) => fetch(`${GATEWAY}${path}`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json', ...(token && { Authorization: `Bearer ${token}` }) },
  body: JSON.stringify(body),
});

// ---------- Setup ----------
const file = fs.readFileSync('sample.mp4');
const cloud = 'test-' + crypto.randomBytes(3).toString('hex');
const { token } = await (await post('/accounts/signup',
  { email: `${cloud}@example.com`, password: 'password123', cloudName: cloud })).json();
const uploader = await (await post('/keys', { role: 'upload' }, token)).json();
const reader = await (await post('/keys', { role: 'read' }, token)).json();
const readHeaders = { 'X-Api-Key': reader.apiKey, 'X-Api-Secret': reader.apiSecret };

// ---------- Upload the video (the Module 5 flow) ----------
const publicId = 'vid_' + crypto.randomBytes(4).toString('hex');
const startUrl = createUploadUrl({
  gatewayUrl: GATEWAY, cloudName: cloud, apiKey: uploader.apiKey, apiSecret: uploader.apiSecret,
  publicId, maxBytes: file.length,
});
const session = await (await post(startUrl.replace(GATEWAY, ''), { totalSize: file.length })).json();
const auth = { 'X-Upload-Token': session.uploadToken };

for (let n = 0; n < session.totalChunks; n++) {
  const body = file.subarray(n * session.chunkSize, (n + 1) * session.chunkSize);
  await fetch(`${GATEWAY}/uploads/${cloud}/${publicId}/chunks/${n}`, {
    method: 'PUT', body, headers: { ...auth, 'X-Checksum-SHA256': sha256(body) },
  });
}
let res = await fetch(`${GATEWAY}/uploads/${cloud}/${publicId}/complete`, { method: 'POST', headers: auth });
check('1. Upload complete, sent to processing', (await res.json()).status === 'UPLOADED');

// ---------- Wait for the worker ----------
let status;
const seen = new Set();
for (let i = 0; i < 120; i++) {
  status = await (await fetch(`${GATEWAY}/uploads/${cloud}/${publicId}`, { headers: auth })).json();
  seen.add(status.status);
  if (status.status === 'READY' || status.status === 'FAILED') break;
  await sleep(1000);
}
check('2. Video became READY', status.status === 'READY',
  `statuses seen: ${[...seen].join(' → ')}${status.error ? ' / ' + status.error : ''}`);

// ---------- Check what the worker produced ----------
check('3. Never above the original (720p source)', status.renditions.join() === '360p,720p', status.renditions.join(', '));

res = await fetch(`${GATEWAY}/videos/${cloud}/${publicId}/hls/master.m3u8`, { headers: readHeaders });
const master = await res.text();
check('4. Master playlist exists and lists 2 qualities',
  res.status === 200 && (master.match(/#EXT-X-STREAM-INF/g) || []).length === 2);
console.log(master);

res = await fetch(`${GATEWAY}/videos/${cloud}/${publicId}/hls/360p/index.m3u8`, { headers: readHeaders });
const playlist = await res.text();
const segments = (playlist.match(/\.ts/g) || []).length;
check('5. 20 s video → 5 segments of 4 s', segments === 5, `${segments} segments`);

res = await fetch(`${GATEWAY}/videos/${cloud}/${publicId}/hls/720p/seg0.ts`, { headers: readHeaders });
check('6. A segment can be downloaded', res.status === 200, `${(await res.arrayBuffer()).byteLength} bytes`);

res = await fetch(`${GATEWAY}/videos/${cloud}/${publicId}/thumb.jpg`, { headers: readHeaders });
check('7. Thumbnail exists', res.status === 200);

res = await fetch(`${GATEWAY}/videos/${cloud}/${publicId}/chunk_0`, { headers: readHeaders });
check('8. Original chunks were deleted', res.status === 404, `status ${res.status}`);