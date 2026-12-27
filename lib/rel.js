'use strict';
// The pack's private shelf: one DRAFT release (only people who can push to the repo see drafts; everything on it is sealed as well).
const { spawnSync } = require('child_process');
const REPO = process.env.PACK_REPO || process.env.GITHUB_REPOSITORY || 'KvNrysn/lead-runner';
const nap = (ms) => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
function gh(args, { input, raw = false, tries = 5 } = {}) {
  let last = '';
  for (let t = 1; t <= tries; t++) {
    const r = spawnSync('gh', args, { input, maxBuffer: 1 << 30, windowsHide: true, timeout: 900000 });
    if (r.status === 0) return raw ? r.stdout : r.stdout.toString('utf8');
    last = String(r.stderr || (r.error && r.error.message) || '').slice(0, 200);
    if (t < tries) nap(4000 * t);
  }
  throw new Error(`gh ${args[0]} ${args[1] || ''} failed: ${last}`);
}
function find(name) {
  const list = JSON.parse(gh(['api', `repos/${REPO}/releases?per_page=100`]));
  return list.find(r => r.draft && r.name === `pack-${name}`) || null;
}
const refresh = (rel) => JSON.parse(gh(['api', `repos/${REPO}/releases/${rel.id}`]));
const create = (name) => JSON.parse(gh(['api', '-X', 'POST', `repos/${REPO}/releases`, '--input', '-'], { input: JSON.stringify({ tag_name: `pack-${name}`, name: `pack-${name}`, draft: true, body: '{}' }) }));
const status = (rel) => { try { return JSON.parse(rel.body || '{}'); } catch { return {}; } };
const setStatus = (rel, s) => gh(['api', '-X', 'PATCH', `repos/${REPO}/releases/${rel.id}`, '--input', '-'], { input: JSON.stringify({ body: JSON.stringify(s), draft: true }) });
const download = (asset) => gh(['api', '-H', 'Accept: application/octet-stream', `repos/${REPO}/releases/assets/${asset.id}`], { raw: true });
const removeAsset = (asset) => gh(['api', '-X', 'DELETE', `repos/${REPO}/releases/assets/${asset.id}`]);
const removeRelease = (rel) => gh(['api', '-X', 'DELETE', `repos/${REPO}/releases/${rel.id}`]);
function upload(rel, file, name) {
  return JSON.parse(gh(['api', '-X', 'POST', '-H', 'Content-Type: application/octet-stream', `https://uploads.github.com/repos/${REPO}/releases/${rel.id}/assets?name=${encodeURIComponent(name)}`, '--input', file], { tries: 4 }));
}
/** The newest finished upload called <prefix>-<number>.bin */
const newest = (rel, prefix) => (rel.assets || []).filter(a => a.state === 'uploaded' && a.name.startsWith(`${prefix}-`)).sort((a, b) => Number(b.name.match(/(\d+)\.bin$/)[1]) - Number(a.name.match(/(\d+)\.bin$/)[1]));
module.exports = { REPO, gh, find, refresh, create, status, setStatus, download, removeAsset, removeRelease, upload, newest };
