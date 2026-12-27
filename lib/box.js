'use strict';
// Sealed boxes for the pack job: gzip + AES-256-GCM. The key is the secret PACK_KEY (64 hex characters), never in this repo.
const crypto = require('crypto'), zlib = require('zlib');
const MAGIC = Buffer.from('BOX1');
const key = (hex) => { if (!/^[0-9a-f]{64}$/i.test(String(hex || '').trim())) throw new Error('PACK_KEY is missing or not 64 hex characters'); return Buffer.from(hex.trim(), 'hex'); };
function seal(buf, hex) {
  const iv = crypto.randomBytes(12), c = crypto.createCipheriv('aes-256-gcm', key(hex), iv);
  const body = Buffer.concat([c.update(zlib.gzipSync(buf)), c.final()]);
  return Buffer.concat([MAGIC, iv, c.getAuthTag(), body]);
}
function open(box, hex) {
  if (!box.subarray(0, 4).equals(MAGIC)) throw new Error('not a sealed box');
  const d = crypto.createDecipheriv('aes-256-gcm', key(hex), box.subarray(4, 16)); d.setAuthTag(box.subarray(16, 32));
  return zlib.gunzipSync(Buffer.concat([d.update(box.subarray(32)), d.final()]));
}
const sealJson = (o, hex) => seal(Buffer.from(JSON.stringify(o)), hex), openJson = (b, hex) => JSON.parse(open(b, hex).toString('utf8'));
module.exports = { seal, open, sealJson, openJson };
