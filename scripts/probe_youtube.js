'use strict';
// Does YouTube answer THIS machine like a normal visitor? Run first, before any lead is touched.
// Loads 5 well-known public videos' watch pages and 1 channel page, one every 4 s (about 0.25 per second, far under the
// ~1 per second that got the laptop throttled). Prints counts only. Exit 0 = fine, exit 3 = blocked or throttled.
const https = require('https');

const VIDEOS = ['dQw4w9WgXcQ', 'jNQXAC9IJRY', '9bZkp7q19f0', 'kJQP7kiw5Fk', 'YE7VzlLtp-4'];
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

function get(url) {
  return new Promise((resolve) => {
    const req = https.get(url, { headers: { 'Accept-Language': 'en-US,en;q=0.9', 'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36' }, maxHeaderSize: 131072, timeout: 20000 }, (res) => {
      let body = ''; res.setEncoding('utf8');
      res.on('data', (d) => { if (body.length < 3_000_000) body += d; });
      res.on('end', () => resolve({ status: res.statusCode, location: String(res.headers.location || ''), body }));
    });
    req.on('timeout', () => { req.destroy(); resolve({ status: 0, location: '', body: '' }); });
    req.on('error', () => resolve({ status: 0, location: '', body: '' }));
  });
}

(async () => {
  let ok = 0, sorry = 0, wall = 0, other = 0, noCaptionsField = 0; const play = {}; let hasAsr = 0;
  for (const v of VIDEOS) {
    const r = await get(`https://www.youtube.com/watch?v=${v}&hl=en`);
    if (r.status >= 300 && r.status < 400 && /google\.[a-z.]+\/sorry/i.test(r.location)) sorry++;
    else if (r.status === 200 && r.body.includes('ytInitialPlayerResponse')) {
      ok++; if (!r.body.includes('"captionTracks":[')) noCaptionsField++;
      const m = r.body.match(/"playabilityStatus":\{"status":"([A-Z_]+)"/); const k = m ? m[1] : 'none'; play[k] = (play[k] || 0) + 1;
      if (r.body.includes('"kind":"asr"')) hasAsr++;
    }
    else if (r.status === 200) wall++;
    else other++;
    await sleep(4000);
  }
  const ch = await get('https://www.youtube.com/@YouTube/about');
  const chOk = ch.status === 200 && ch.body.includes('ytInitialData');
  console.log(`YouTube probe: playability ${JSON.stringify(play)}, pages with caption list ${ok - noCaptionsField}/${ok}, auto-captions seen ${hasAsr}; watch pages ok ${ok}/5, google-sorry ${sorry}, bot-wall/consent ${wall}, other ${other}; channel page ${chOk ? 'ok' : 'NOT ok'}`);
  // Rick Astley / first video / Gangnam / Despacito-era songs all have captions; at least 3 of 5 must show the caption list.
  const needCaptions = process.env.PROBE_NEED_CAPTIONS !== '0';
  // PROBE_NEED_WATCH=0 (language check done by the laptop / skipped): the cloud never loads /watch pages, so only the channel page must work.
  const needWatch = process.env.PROBE_NEED_WATCH !== '0';
  const good = chOk && (!needWatch || (ok >= 4 && (!needCaptions || (ok - noCaptionsField) >= 3)));
  if (!good) { console.log('::error::YouTube is blocking or throttling this runner. Nothing was filtered.'); process.exit(3); }
})();
