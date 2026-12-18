'use strict';
// Experiment: which ways of asking YouTube for a video's auto-caption languages still work from THIS machine?
// Counts only (playability status, whether a caption list came back). Saved to the private database (runtime_state 'cloudtest:routes').
const https = require('https');
const path = require('path');
const CODE = path.resolve(process.env.CODE_DIR || 'code');
const VIDEOS = ['dQw4w9WgXcQ', 'jNQXAC9IJRY', '9bZkp7q19f0', 'kJQP7kiw5Fk', 'YE7VzlLtp-4', 'e-ORhEE9VVg', 'fJ9rUzIMcZQ', 'OPf0YbXqDm0'];
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

function req(method, url, headers, body) {
  return new Promise((resolve) => {
    const u = new URL(url);
    const r = https.request({ method, hostname: u.hostname, path: u.pathname + u.search, headers, maxHeaderSize: 131072, timeout: 20000 }, (res) => {
      let b = ''; res.setEncoding('utf8'); res.on('data', d => { if (b.length < 3e6) b += d; }); res.on('end', () => resolve({ status: res.statusCode, body: b }));
    });
    r.on('timeout', () => { r.destroy(); resolve({ status: 0, body: '' }); }); r.on('error', () => resolve({ status: 0, body: '' }));
    if (body) r.write(body); r.end();
  });
}
const CLIENTS = {
  android: { ua: 'com.google.android.youtube/19.09.37 (Linux; U; Android 11) gzip', ctx: { clientName: 'ANDROID', clientVersion: '19.09.37', androidSdkVersion: 30, hl: 'en' } },
  ios: { ua: 'com.google.ios.youtube/19.09.3 (iPhone14,3; U; CPU iOS 15_6 like Mac OS X)', ctx: { clientName: 'IOS', clientVersion: '19.09.3', deviceModel: 'iPhone14,3', hl: 'en' } },
  tv_embed: { ua: 'Mozilla/5.0', ctx: { clientName: 'TVHTML5_SIMPLY_EMBEDDED_PLAYER', clientVersion: '2.0', hl: 'en' }, third: true },
  web_embed: { ua: 'Mozilla/5.0 (X11; Linux x86_64) Chrome/124.0 Safari/537.36', ctx: { clientName: 'WEB_EMBEDDED_PLAYER', clientVersion: '1.20240101.00.00', hl: 'en' }, third: true },
  mweb: { ua: 'Mozilla/5.0 (Linux; Android 11) Chrome/124.0 Mobile Safari/537.36', ctx: { clientName: 'MWEB', clientVersion: '2.20240101.00.00', hl: 'en' } },
};
(async () => {
  const out = {};
  for (const [name, c] of Object.entries(CLIENTS)) {
    const play = {}; let withList = 0, withAsr = 0, failed = 0;
    for (const v of VIDEOS) {
      const payload = { context: { client: c.ctx, ...(c.third ? { thirdParty: { embedUrl: 'https://www.google.com' } } : {}) }, videoId: v, contentCheckOk: true, racyCheckOk: true };
      const r = await req('POST', 'https://www.youtube.com/youtubei/v1/player?prettyPrint=false', { 'Content-Type': 'application/json', 'User-Agent': c.ua, 'Accept-Language': 'en-US,en;q=0.9' }, JSON.stringify(payload));
      let j = null; try { j = JSON.parse(r.body); } catch { /* not json */ }
      if (!j) { failed++; await sleep(2500); continue; }
      const st = (j.playabilityStatus && j.playabilityStatus.status) || 'none'; play[st] = (play[st] || 0) + 1;
      const tracks = j.captions && j.captions.playerCaptionsTracklistRenderer && j.captions.playerCaptionsTracklistRenderer.captionTracks;
      if (Array.isArray(tracks)) { withList++; if (tracks.some(t => t.kind === 'asr')) withAsr++; }
      await sleep(2500);
    }
    out[name] = { playability: play, withCaptionList: withList, withAsr, failed, of: VIDEOS.length };
  }
  // the plain page, for comparison
  { const play = {}; let withList = 0;
    for (const v of VIDEOS) { const r = await req('GET', `https://www.youtube.com/watch?v=${v}&hl=en`, { 'Accept-Language': 'en-US,en;q=0.9', 'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) Chrome/124.0 Safari/537.36' });
      const m = r.body.match(/"playabilityStatus":\{"status":"([A-Z_]+)"/); const k = m ? m[1] : 'none'; play[k] = (play[k] || 0) + 1; if (r.body.includes('"captionTracks":[')) withList++; await sleep(2500); }
    out.watch_page = { playability: play, withCaptionList: withList, of: VIDEOS.length }; }
  console.log('ROUTES ' + JSON.stringify(out));
  const { getSupabase } = require(path.join(CODE, 'src', 'supabaseClient'));
  await getSupabase().from('runtime_state').upsert({ key: 'cloudtest:routes', value_json: { at: new Date().toISOString(), out } }, { onConflict: 'key' });
})();
