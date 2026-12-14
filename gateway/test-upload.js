// Run with MongoDB, storage node and gateway running:   node test-upload.js
import crypto from 'node:crypto';
import { createUploadUrl } from '../sdk/index.js';

const GATEWAY = 'http://localhost:3000';
const check = (name, ok, details = '') => console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}  ${details}`);
const sha256 = (bytes) => crypto.createHash('sha256').update(bytes).digest('hex');

const post = (path, body, token) => fetch(`${GATEWAY}${path}`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json', ...(token && { Authorization: `Bearer ${token}` }) },
  body: JSON.stringify(body),
});

// ---------- Setup: fresh account, an upload key and a read key ----------
const cloud = 'test-' + crypto.randomBytes(3).toString('hex');
const { token } = await (await post('/accounts/signup',
  { email: `${cloud}@example.com`, password: 'password123', cloudName: cloud })).json();
const uploader = await (await post('/keys', { role: 'upload' }, token)).json();
const reader = await (await post('/keys', { role: 'read' }, token)).json();

const file = crypto.randomBytes(25 * 1024 * 1024);   // 25 MB → 3 chunks of 10 + 10 + 5 MB
const publicId = 'vid_' + crypto.randomBytes(4).toString('hex');
const startUrl = createUploadUrl({
  gatewayUrl: GATEWAY, cloudName: cloud, apiKey: uploader.apiKey, apiSecret: uploader.apiSecret,
  publicId, maxBytes: file.length,
});

// Helpers for the upload session
let session;
const chunkBytes = (n) => file.subarray(n * session.chunkSize, Math.min((n + 1) * session.chunkSize, file.length));
const sendChunk = (n, { body = chunkBytes(n), checksum = sha256(body), uploadToken = session.uploadToken } = {}) =>
  fetch(`${GATEWAY}/uploads/${cloud}/${publicId}/chunks/${n}`, {
    method: 'PUT', body, headers: { 'X-Upload-Token': uploadToken, 'X-Checksum-SHA256': checksum },
  });
const status = async () => (await fetch(`${GATEWAY}/uploads/${cloud}/${publicId}`,
  { headers: { 'X-Upload-Token': session.uploadToken } })).json();
const complete = () => fetch(`${GATEWAY}/uploads/${cloud}/${publicId}/complete`,
  { method: 'POST', headers: { 'X-Upload-Token': session.uploadToken } });

// 1. START
let res = await post(startUrl.replace(GATEWAY, ''), { totalSize: file.length });
session = await res.json();
check('1. START gives a token and the chunk plan', res.status === 201 && session.totalChunks === 3,
  `${session.totalChunks} chunks of ${session.chunkSize / 1048576} MB`);

// 2. START again with the same URL (a copied URL)
res = await post(startUrl.replace(GATEWAY, ''), { totalSize: file.length });
check('2. Second START → 409', res.status === 409, (await res.json()).error);

// 3. Chunk with a wrong token
res = await sendChunk(0, { uploadToken: 'guessed' });
check('3. Chunk with wrong token → 401', res.status === 401, `status ${res.status}`);

// 4. Chunk 0, correct
res = await sendChunk(0);
check('4. Chunk 0 accepted', res.status === 201, `status ${res.status}`);

// 5. Chunk 1 with a wrong checksum (damaged on the way)
res = await sendChunk(1, { checksum: 'f'.repeat(64) });
check('5. Wrong checksum → 400', res.status === 400, `status ${res.status}`);

// 6. Chunk 1 with the wrong size
res = await sendChunk(1, { body: chunkBytes(1).subarray(0, 1000) });
check('6. Wrong chunk size → 400', res.status === 400, (await res.json()).error);

// 7. Status: "what do you have?"
let s = await status();
check('7. Status shows what is missing', s.received.join() === '0' && s.missing.join() === '1,2',
  `received [${s.received}] missing [${s.missing}]`);

// 8. Complete too early
res = await complete();
check('8. Complete with missing chunks → 409', res.status === 409, JSON.stringify((await res.json()).missing));

// 9. The rest, OUT OF ORDER (last chunk first)
res = await sendChunk(2);
const res2 = await sendChunk(1);
check('9. Chunks 2 then 1 accepted', res.status === 201 && res2.status === 201);

// 10. Retry of a chunk we already have (e.g. the reply got lost)
res = await sendChunk(1);
check('10. Retrying an identical chunk is harmless', res.status === 200, (await res.json()).status);

// 11. Complete
res = await complete();
check('11. Complete → UPLOADED', res.status === 200, (await res.json()).status);

// 12. No chunks after completion
res = await sendChunk(0);
check('12. Chunk after completion → 401/409', [401, 409].includes(res.status), `status ${res.status}`);

// 13. Read the chunks back in order and compare with the original file
const parts = [];
for (let n = 0; n < 3; n++) {
  const r = await fetch(`${GATEWAY}/videos/${cloud}/${publicId}/chunk_${n}`,
    { headers: { 'X-Api-Key': reader.apiKey, 'X-Api-Secret': reader.apiSecret } });
  parts.push(Buffer.from(await r.arrayBuffer()));
}
check('13. Chunks read in order = original file', sha256(Buffer.concat(parts)) === sha256(file));

// 14. A file larger than the URL allows
const smallUrl = createUploadUrl({
  gatewayUrl: GATEWAY, cloudName: cloud, apiKey: uploader.apiKey, apiSecret: uploader.apiSecret,
  publicId: 'vid_small', maxBytes: 1000,
});
res = await post(smallUrl.replace(GATEWAY, ''), { totalSize: file.length });
check('14. START larger than max_bytes → 413', res.status === 413, (await res.json()).error);