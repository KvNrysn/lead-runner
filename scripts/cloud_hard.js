'use strict';
// One cloud round of the lead filters (about 5.5 hours), then it stops cleanly so the next round can chain.
//   node scripts/cloud_hard.js          (run from the runner repo root; the private scraper code is checked out in ./code)
// Prints COUNTS ONLY. Lead ids, names and the filter's own text never reach the (public) job log.
//
// MODE=pipeline (the normal one): runs EXACTLY what the laptop's "Run everything" button runs, minus the scrape:
//     node src/cli.js run --stages=<CLOUD_STAGES> --hard=all [--ai=all]
//   so leads are picked, routed and written by the same code, into the same Supabase tables, under the same locks and stop flags.
// MODE=recheck (one-off): the laptop's re-check of the leads already waiting in leads_2_hard_pass under the updated rules
//     (scripts/recycleRefilterHard.js with HARD_RECHECK_PRUNE=1), progress kept in Supabase runtime_state 'recheck:done'.
//
// Safety, in order:
//   1. The laptop's own stop/pause flags are honoured (the Outbox Stop button stops the cloud too).
//   2. Probe YouTube. Blocked or throttled -> exit 3, nothing touched.
//   3. Run the real filter with its text sent to a private file. It takes the same Supabase lease the laptop uses, so laptop
//      and cloud can never filter at once. Watch it every 30 s:
//        - YouTube answering "go away" (block alarm) -> kill it, exit 3. A throttled check must never become a pass.
//        - budget used up -> graceful stop (SIGINT: the filter finishes what it can write).
// Exit codes: 0 round finished (more=yes|wait|no in the step output), 3 YouTube blocked, 1 anything else.
const fs = require('fs');
const path = require('path');
const { spawn, spawnSync } = require('child_process');
const { isDeepStrictEqual } = require('util');
const { LogParser, blockAlarm } = require('../lib/logparse');

const CODE = path.resolve(process.env.CODE_DIR || 'code');
const BUDGET_MIN = Number(process.env.BUDGET_MIN || 320);
const MODE = process.env.CLOUD_MODE || 'pipeline';
const STAGES = process.env.CLOUD_STAGES || 'hardfilter';
const WORK = path.resolve('work'); fs.mkdirSync(WORK, { recursive: true });
// Two machines at once (variable CLOUD_SHARDS=2): each takes its own half of the waiting list (FILTER_SPLIT) and keeps its own notes.
const SHARDS = MODE === 'pipeline' && !STAGES.includes('hardfilter') ? Math.max(1, Number(process.env.CLOUD_SHARDS || 1)) : 1;
const SHARD = Math.max(1, Number(process.env.CLOUD_SHARD || 1));
if (SHARD > 1) process.env.CLOUD_KEY_PREFIX = `cloudrun${SHARD}`;
// MODE=lines (personalize.yml) has its own note: sharing the filter's would make the two overwrite each other
// The first filter has its own job (hard.yml) beside the AI filter's: own notes, own could-not-check memory, own chain lock.
const HARD_ONLY = MODE === 'pipeline' && STAGES === 'hardfilter';
const QUOTA_RESERVE = Number(process.env.CLOUD_QUOTA_RESERVE || 8000);   // YouTube units a day left for contact search and lines
const RQ_KEY = HARD_ONLY ? 'cloud:retry-queue:hard' : MODE === 'lines' ? 'cloud:retry-queue:lines' : SHARD > 1 ? `cloud:retry-queue:${SHARD}` : 'cloud:retry-queue';
const out = (k, v) => { if (process.env.GITHUB_OUTPUT) fs.appendFileSync(process.env.GITHUB_OUTPUT, `${k}=${v}\n`); };
const LOGLINES = []; let SB = null;
const say = (m) => { const l = `[${new Date().toISOString().slice(11, 19)}] ${m}`; console.log(l); LOGLINES.push(l); };
// the same counts-only lines, saved in the private database, because the public log cannot be read back from the laptop
async function finish(code) {
  try { if (SB) await require(path.join(CODE, 'src', 'utils', 'dbMeter')).syncRows(SB, Date.now(), true); } catch { /* the count is a bonus */ }
  try { if (SB) await SB.from('runtime_state').upsert({ key: (process.env.CLOUD_KEY_PREFIX || 'cloudrun') + ':last', value_json: { at: new Date().toISOString(), code, lines: LOGLINES.slice(-60) } }, { onConflict: 'key' }); } catch { /* ignore */ }
  process.exit(code);
}
// Today's share of the free database (code/src/utils/dbMeter.js): used up = no new round until 00:00 UTC, a running one stops by itself.
async function overShare(supabase) { try { const m = require(path.join(CODE, 'src', 'utils', 'dbMeter')); await m.syncRows(supabase); return m.overBrake(say); } catch { return false; } }
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

async function stopRequested(supabase) {
  const r = await supabase.from('runtime_state').select('key,value_json').in('key', ['stop_flag', 'pause_flag']);
  return !r.error && (r.data || []).some(x => x.value_json && x.value_json.active === true);
}
async function quotaSpent(supabase) {
  const r = await supabase.from('youtube_api_keys').select('key_name,used_today,daily_limit').like('key_name', 'KEY_%');
  if (r.error || !r.data.length) return false;
  return r.data.every(k => k.used_today >= (k.daily_limit || 10000) - 5);
}
async function quotaLeft(supabase) {
  const r = await supabase.from('youtube_api_keys').select('key_name,used_today,daily_limit,last_used_at').like('key_name', 'KEY_%');
  if (r.error || !r.data.length) return Infinity;
  const day = (d) => new Date(d).toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
  const used = (k) => (k.last_used_at && day(k.last_used_at) === day(Date.now()) ? k.used_today || 0 : 0);   // an older count is yesterday's
  return r.data.reduce((n, k) => n + Math.max(0, (k.daily_limit || 10000) - used(k)), 0);
}
// Every key used up TODAY (Pacific time: the counts are only reset when a filter loads the keys, so yesterday's still show).
async function spentForToday(supabase) {
  const r = await supabase.from('youtube_api_keys').select('key_name,used_today,daily_limit,last_used_at').like('key_name', 'KEY_%');
  if (r.error || !r.data.length) return false;
  const day = (d) => new Date(d).toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
  return r.data.every(k => k.used_today >= (k.daily_limit || 10000) - 5 && k.last_used_at && day(k.last_used_at) === day(Date.now()));
}
// The first filter only gets what would be wasted (Kevin, 24 Dec 2026): the last hours before the allowance resets at midnight
// Pacific. The AI filter has the rest of the day to itself.
const SPARE_HOURS = Number(process.env.CLOUD_HARD_WINDOW_H || 5);
function hoursToReset() {
  const [h, m] = new Date().toLocaleTimeString('en-GB', { timeZone: 'America/Los_Angeles', hourCycle: 'h23' }).split(':').map(Number);
  return 24 - h - m / 60;
}
async function waitingRaw(supabase) {
  const r = await supabase.from('leads_1_scraped').select('id', { count: 'exact', head: true });
  return r.error ? null : r.count;
}

async function passIds(supabase) {
  const ids = new Set(); let from = 0;
  for (;;) {
    const r = await supabase.from('leads_2_hard_pass').select('channelId').order('id').range(from, from + 999);
    if (r.error) throw new Error('could not read the waiting list: ' + r.error.message);
    if (!r.data.length) break; r.data.forEach(x => ids.add(x.channelId)); from += 1000;
  }
  return ids;
}
const SKIP_SPOKEN = process.env.CLOUD_SPOKEN === 'skip';
const REMOTE_SPOKEN = process.env.CLOUD_SPOKEN === 'remote';   // the laptop does the spoken-language check when it is on

async function buildRemaining(supabase) {
  const doneRow = await supabase.from('runtime_state').select('value_json').eq('key', 'recheck:done').maybeSingle();
  if (doneRow.error) throw new Error('could not read the done-list: ' + doneRow.error.message);
  const done = new Set((doneRow.data && doneRow.data.value_json && doneRow.data.value_json.ids) || []);
  const rest = []; let from = 0, all = 0;
  for (;;) {
    let r;
    for (let t = 0; t < 5; t++) { r = await supabase.from('leads_2_hard_pass').select('channelId,channelHandle,channelName,email').order('id').range(from, from + 999); if (!r.error) break; await sleep(3000); }
    if (r.error) throw new Error('could not read the waiting list: ' + r.error.message);
    if (!r.data.length) break;
    for (const x of r.data) { all++; if (!done.has(x.channelId)) rest.push({ ...x, email: x.email || '', priorOutcome: 'hard_pass_cloud' }); }
    from += 1000;
  }
  return { rest, all, done };
}
async function saveDone(supabase, done, newlyPassed) {
  const ids = [...new Set([...done, ...newlyPassed])];
  const r = await supabase.from('runtime_state').upsert({ key: 'recheck:done', value_json: { ids, updatedAt: new Date().toISOString() } }, { onConflict: 'key' });
  if (r.error) throw new Error('could not save the done-list: ' + r.error.message);
  return ids.length;
}

(async () => {
  const { getSupabase } = require(path.join(CODE, 'src', 'supabaseClient'));
  const supabase = getSupabase(); SB = supabase;

  if (await stopRequested(supabase)) { say('a stop or pause was requested (Outbox Stop button): not starting; chain ends'); out('more', 'no'); return finish(0); }

  // Everything here waits when the daily share is used up, the line writer too (Kevin, 1 Jan 2027).
  if (MODE !== 'aitest' && await overShare(supabase)) { say("today's share of the free database is used up: waiting for tomorrow"); out('more', 'wait'); return finish(0); }

  if (process.env.SKIP_PROBE !== '1') {
    const pr = spawnSync('node', [path.join(__dirname, 'probe_youtube.js')], { encoding: 'utf8', env: { ...process.env, PROBE_NEED_CAPTIONS: (SKIP_SPOKEN || REMOTE_SPOKEN) ? '0' : '1', PROBE_NEED_WATCH: (SKIP_SPOKEN || REMOTE_SPOKEN) ? '0' : '1' } });
    process.stdout.write(pr.stdout || '');
    await supabase.from('runtime_state').upsert({ key: 'cloudrun:probe', value_json: { at: new Date().toISOString(), exit: pr.status, text: String(pr.stdout || '').slice(0, 600) } }, { onConflict: 'key' });
    if (pr.status !== 0) { out('blocked', 'yes'); return finish(3); }
  }

  // AI-only chain (no hard filter): progress is the waiting list shrinking, and a used-up Claude limit means wait, not hard filter.
  const AI_ONLY = MODE === 'pipeline' && !STAGES.includes('hardfilter');
  const waitingPass = async () => { const r = await supabase.from('leads_2_hard_pass').select('id', { count: 'exact', head: true }); return r.error ? null : r.count; };
  if (AI_ONLY && process.env.CLAUDE_OK === 'no') { say('Claude cannot answer now (plan limit or token): trying again in 30 minutes'); out('more', 'wait'); return finish(0); }
  if (MODE === 'lines' && process.env.CLAUDE_OK === 'no') { say('Claude cannot answer now (plan limit or token): trying again in 30 minutes'); out('more', 'wait'); return finish(0); }
  // no allowance = nothing can be filtered, and trying would only spend Claude on contact retries that cannot finish
  if ((AI_ONLY || HARD_ONLY) && await spentForToday(supabase)) { say('the YouTube allowance for today is used up: waiting for the reset'); out('more', 'wait'); return finish(0); }
  // the AI filter's share is already all that is left: do not even start (Kevin, 2 Jan 2027)
  if (HARD_ONLY && await quotaLeft(supabase) <= QUOTA_RESERVE) { say(`only the ${QUOTA_RESERVE} YouTube units kept for the AI filter are left: the first filter waits for the reset`); out('more', 'wait'); return finish(0); }
  // the old lists are tidied here too (the first filter, which does it otherwise, may be off); one machine only
  if (AI_ONLY && SHARD === 1) {
    try {
      const moved = await require(path.join(CODE, 'src', 'utils', 'tidyLists')).tidyLists({ apply: true, sb: supabase, log: () => {} });
      say(`old lists tidied: ${Object.values(moved).reduce((n, m) => n + m.rejected, 0)} rejected, ${Object.values(moved).reduce((n, m) => n + m.backInLine, 0)} back in line`);
    } catch (e) { say('could not tidy the old lists this time: ' + String(e.message).slice(0, 120)); }
  }
  if (HARD_ONLY && hoursToReset() > SPARE_HOURS) { say(`the first filter runs in the last ${SPARE_HOURS} hours before the YouTube reset; ${hoursToReset().toFixed(1)} h to go`); out('more', 'wait'); return finish(0); }
  const passBefore = AI_ONLY ? await waitingPass() : null;
  if (AI_ONLY) say(`leads waiting for the AI filter: ${passBefore}`);

  if (SHARD > SHARDS) { say(`machine ${SHARD} is not needed (CLOUD_SHARDS=${SHARDS}): chain ends`); out('more', 'no'); return finish(0); }
  let args, env = { ...process.env, SPOKEN_ADAPTIVE: '1', FORCE_COLOR: '0' };
  if (SHARDS > 1) { env.FILTER_SPLIT = `${SHARD - 1}/${SHARDS}`; say(`machine ${SHARD} of ${SHARDS}`); }
  if (REMOTE_SPOKEN) say('CLOUD_SPOKEN=remote: the spoken-language check is done by the laptop when it is on, skipped when it is off');
  if (SKIP_SPOKEN) { env.HARDFILTER_SPOKEN_LANG = 'false'; say('CLOUD_SPOKEN=skip: the spoken-language check (YouTube blocks it from here) is OFF; leads that pass are listed for a laptop check'); }
  let before = null;
  let recheckState = null;
  const survivors = path.join(WORK, 'survivors.json'), logFile = path.join(WORK, 'filter.log');
  if (MODE === 'recheck') {
    const { rest, all, done } = await buildRemaining(supabase);
    say(`waiting list ${all}, already passed in earlier rounds ${done.size}, still to check ${rest.length}`);
    if (!rest.length) { say('nothing left to check'); out('more', 'no'); return finish(0); }
    const input = path.join(WORK, 'input.json'); fs.writeFileSync(input, JSON.stringify(rest));
    args = ['scripts/recycleRefilterHard.js', `--input=${input}`, '--no-resume', `--survivors-out=${survivors}`];
    env.HARD_RECHECK_PRUNE = '1'; recheckState = { done, before: rest.length };
  } else if (MODE === 'lines') {
    // personalization lines only, beside the filter rounds (own lock, own notes)
    // no laptop (asleep, off, or YouTube is refusing it): do not start, or Claude is asked about videos nobody can open
    const h = await supabase.from('runtime_state').select('value_json').eq('key', 'proof:laptop').maybeSingle();
    const seen = Date.parse((h.data && h.data.value_json && h.data.value_json.at) || 0);
    // PROOF_STOCK=read (1 Jan 2027): the laptop left the videos' words and pictures on the private shelf, so it may be off
    if (process.env.PROOF_STOCK !== 'read' && !(Date.now() - seen < 180000)) { say('the laptop helper is not available: no Claude used, looking again in 30 minutes'); out('more', 'wait'); return finish(0); }
    args = ['scripts/personalize.js', `--limit=${process.env.CLOUD_PERSONALIZE_N || 15}`];
  } else if (MODE === 'aitest') {
    // Cloud-vs-laptop comparison: the AI filter's own no-save test path on a fixed list kept in the private database.
    // Nothing reaches the real lists; verdicts land only in the capture table.
    const t = await supabase.from('runtime_state').select('value_json').eq('key', 'cloudtest:leads').maybeSingle();
    if (t.error || !t.data) throw new Error('no test lead list saved');
    const listFile = path.join(WORK, 'testleads.json'); fs.writeFileSync(listFile, JSON.stringify(t.data.value_json.leads));
    Object.assign(env, { FILTER_TEST_LEADS: listFile, FILTER_TEST_IGNORE_DONE: '1', FILTER_SETTLED_GUARD: '0' });
    delete env.FILTER_SESSION_LIVE;
    args = ['scripts/aiAutoRun.js', '--test', `--limit=${t.data.value_json.leads.length}`];
    say(`comparison test: ${t.data.value_json.leads.length} leads, nothing is saved to the real lists`);
  } else {
    const waiting = await waitingRaw(supabase);
    say(`stages: ${STAGES}; raw leads waiting: ${waiting === null ? 'unknown' : waiting}`);
    if (SKIP_SPOKEN) before = await passIds(supabase);
    // --until-quota like the Outbox button: YouTube quota running out in one stage does not stop the stages after it
    // only the first of two machines writes the lines: two writing at once would do the same leads twice
    const runStages = SHARD > 1 ? STAGES.split(',').filter(x => x !== 'personalize').join(',') : STAGES;
    args = ['src/cli.js', 'run', '--until-quota', `--stages=${runStages}`, `--hard=${process.env.CLOUD_HARD_N || 'all'}`];
    if (STAGES.includes('aifilter')) args.push(`--ai=${process.env.CLOUD_AI_N || 'all'}`);
    if (runStages.includes('personalize') && process.env.CLOUD_PERSONALIZE_N) args.push(`--personalize=${process.env.CLOUD_PERSONALIZE_N}`);
  }

  // The filters remember which leads could not be checked (they go to the back of the queue) in a local file. This machine is thrown
  // away after each round, so the memory is kept in Supabase; without it every round picks the same stuck leads again.
  const rqFile = path.join(WORK, 'retry-queue.json'); env.RETRY_QUEUE_FILE = rqFile;
  const rq = MODE === 'aitest' ? { data: null } : await supabase.from('runtime_state').select('value_json').eq('key', RQ_KEY).maybeSingle();
  if (rq.error) throw new Error('could not read the could-not-check memory: ' + rq.error.message);
  if (rq.data && rq.data.value_json) {
    // Some websites block the cloud but open on the laptop. After 3 failed goes the filter believes "it does not load" and shelves the
    // lead for ~30 days, so the cloud never gives a lead a 4th go: it is marked "failed just now" for good, stays on the waiting list
    // untouched, and the laptop (which does not read this memory) checks it.
    const mem = rq.data.value_json; let parked = 0, ready = 0;
    // WEBSITE STOCK (1 Jan 2027): a lead whose website the laptop saved since it was set aside gets its go now, without the laptop.
    let stock = new Map();
    if (process.env.SITE_STOCK === 'read') { try { stock = require(path.resolve(CODE, 'src/filter/siteStock')).shelf().ids(); } catch { say('website stock: could not be read this round'); } }
    // SAVED COPIES (Kevin, 2 Jan 2027): a website that will not open is now read from the web archive's latest copy, so everything
    // set aside only for its website gets one new go. Once per memory: the marker is written after the cleared memory.
    const RESET_KEY = `archive-reset:${RQ_KEY}`;
    if (process.env.ARCHIVE_FALLBACK === 'true' && !HARD_ONLY) {
      const done = await supabase.from('runtime_state').select('key').eq('key', RESET_KEY).maybeSingle();
      if (!done.error && !done.data) {
        let n = 0;
        for (const [id, e] of Object.entries(mem.ai || {})) if (e.tries >= 3 && /website|bot-wall|render|page could not/i.test(e.why || '')) { delete mem.ai[id]; n++; }
        const put = (key, value_json) => supabase.from('runtime_state').upsert({ key, value_json, updated_at: new Date().toISOString() });
        let w = await put(RQ_KEY, mem);
        if (!w.error) w = await put(RESET_KEY, { at: new Date().toISOString(), freed: n });
        if (w.error) throw new Error('could not save the could-not-check memory: ' + w.error.message);
        say(`set aside for their website, now tried again with a saved copy: ${n}`);
      }
    }
    for (const [id, e] of Object.entries(mem.ai || {})) {
      if (e.tries < 3) continue;
      if (stock.has(id) && Date.parse(stock.get(id)) > (Date.parse(e.parkedAt) || 0)) { e.at = '2000-01-01T00:00:00.000Z'; ready++; }
      else { e.at = '9999-01-01T00:00:00.000Z'; parked++; }
    }
    if (ready) say(`websites saved by the laptop, judged now: ${ready}`);
    if (parked) say(`waiting for the laptop (their website does not open from the cloud): ${parked}`);
    fs.writeFileSync(rqFile, JSON.stringify(mem));
  }

  // Owner names (used for the greeting) live in a local file the laptop has. Keep the same file in the database between
  // rounds: without it every round reads every owner again (wasted Claude use) and the new ones are lost.
  const NAMES_KEY = 'cloud:owner-names', namesFile = path.join(CODE, 'data', 'ownerNames.json');
  const names = await supabase.from('runtime_state').select('value_json').eq('key', NAMES_KEY).maybeSingle();
  if (names.error) throw new Error('could not read the owner names: ' + names.error.message);
  if (names.data && names.data.value_json) { fs.mkdirSync(path.dirname(namesFile), { recursive: true }); fs.writeFileSync(namesFile, JSON.stringify(names.data.value_json)); }
  // what the database already holds: only new or changed names go up, added inside the database (the row is not downloaded again)
  const namesSaved = (names.data && names.data.value_json) || {};
  const saveNames = async () => {
    try {
      if (!fs.existsSync(namesFile)) return;
      const fresh = Object.fromEntries(Object.entries(JSON.parse(fs.readFileSync(namesFile, 'utf8')))
        .filter(([id, v]) => !isDeepStrictEqual(namesSaved[id], v)));
      if (!Object.keys(fresh).length) return;
      const w = await supabase.rpc('state_merge', { p_key: NAMES_KEY, p_new: fresh });
      if (w.error) { say('could not save the owner names: ' + w.error.message.slice(0, 120)); return; }
      Object.assign(namesSaved, fresh);
    } catch { say('could not save the owner names this time'); }
  };

  // The laptop reads this memory to find the leads it has to open, so it goes up during the round too, but only when that list changed.
  const parkedNow = () => { try { return Object.values(JSON.parse(fs.readFileSync(rqFile, 'utf8')).ai || {}).filter(e => e.tries >= 3).length; } catch { return 0; } };
  let parkedSaved = parkedNow();
  const saveWaitList = async () => {
    const n = parkedNow(); if (MODE === 'aitest' || n === parkedSaved) return;
    try {
      const w = await supabase.from('runtime_state').upsert({ key: RQ_KEY, value_json: JSON.parse(fs.readFileSync(rqFile, 'utf8')) }, { onConflict: 'key' });
      if (!w.error) { parkedSaved = n; say(`waiting for the laptop: ${n}`); }
    } catch { /* the end of the round saves it */ }
  };
  let lastList = Date.now();

  const logFd = fs.openSync(logFile, 'w');
  const child = spawn('node', args, { cwd: CODE, env, stdio: ['ignore', logFd, logFd], detached: process.platform !== 'win32' });
  // the filter runs as a child of the child: stop the whole group, or it keeps running on its own
  const killAll = () => { try { process.kill(-child.pid, 'SIGKILL'); } catch { child.kill('SIGKILL'); } };
  let exited = null; child.on('exit', (c, s) => { exited = { c, s }; });

  const parser = new LogParser(); let pos = 0, blocked = null, stopSent = false, reserveHit = false;
  const t0 = Date.now(), tick = () => {
    const st = fs.statSync(logFile);
    if (st.size > pos) { const fd = fs.openSync(logFile, 'r'); const b = Buffer.alloc(st.size - pos); fs.readSync(fd, b, 0, b.length, pos); fs.closeSync(fd); pos = st.size; parser.feed(b.toString('utf8')); }
  };
  let lastReport = 0, stopAt = 0, lastNote = 0, lastQuota = 0;
  // Live progress (private database only): what the filter is doing and when, so a slow run can be read while it runs.
  const timeline = []; let seen = 0, carry = '';
  const progress = async () => {
    try {
      const size = fs.statSync(logFile).size;
      if (size > seen) {
        const fd = fs.openSync(logFile, 'r'); const b = Buffer.alloc(size - seen); fs.readSync(fd, b, 0, b.length, seen); fs.closeSync(fd); seen = size;
        const lines = (carry + b.toString('utf8')).split('\n'); carry = lines.pop();
        const at = Math.round((Date.now() - t0) / 1000);
        for (const l of lines) if (/STAGE|Pipeline|▶️|🔁|pass \d|Batch size|DONE|could not|retry|failed|render|limit|answered|outstanding|contact|timeout|timed out|AI FILTER/i.test(l)) timeline.push(`${at}s ${l.trim().slice(0, 170)}`);
        if (timeline.length > 400) timeline.splice(0, timeline.length - 400);
      }
      await supabase.from('runtime_state').upsert({ key: (process.env.CLOUD_KEY_PREFIX || 'cloudrun') + ':progress', value_json: { at: new Date().toISOString(), seconds: Math.round((Date.now() - t0) / 1000), lines: timeline } }, { onConflict: 'key' });
    } catch { /* the progress note is a bonus */ }
  };
  while (!exited) {
    await sleep(Number(process.env.TICK_MS || 30000)); tick();
    if (Date.now() - lastNote >= 180000) { lastNote = Date.now(); await progress(); }   // the notes go up every 3 minutes, the log is still watched every 30 s
    const a = REMOTE_SPOKEN ? { blocked: false } : blockAlarm(parser);   // remote: skipped checks are expected, not a YouTube block
    if (a.blocked && !blocked) { blocked = a.why; say(`YOUTUBE BLOCK ALARM: ${a.why}. Stopping the filter now.`); child.kill('SIGKILL'); break; }
    const mins = (Date.now() - t0) / 60000;
    if (mins >= BUDGET_MIN && !stopSent) { stopSent = true; stopAt = Date.now(); say('time budget used: asking the filter to stop and save'); require(path.join(CODE, 'src', 'utils', 'gracefulStop')).requestStop(); }
    // looked at only after the filter has loaded the keys (that is what starts a new day's counts)
    if (HARD_ONLY && !stopSent && mins >= 1 && Date.now() - lastQuota >= 90000 && (lastQuota = Date.now()) && (await quotaLeft(supabase)) <= QUOTA_RESERVE) { stopSent = true; reserveHit = true; stopAt = Date.now(); say(`YouTube allowance down to the ${QUOTA_RESERVE} kept back: stopping until it resets`); require(path.join(CODE, 'src', 'utils', 'gracefulStop')).requestStop(); }
    if (stopSent && Date.now() - stopAt > 900000 && !exited) { say('the filter did not finish saving in 15 minutes: stopping it now (unfinished leads stay waiting)'); killAll(); }
    // the reset passed while running: what is left belongs to the AI filter
    if (HARD_ONLY && !stopSent && hoursToReset() > SPARE_HOURS) { stopSent = true; reserveHit = true; stopAt = Date.now(); say('the YouTube allowance has reset: the first filter stops here for today'); require(path.join(CODE, 'src', 'utils', 'gracefulStop')).requestStop(); }
    if (Date.now() - lastList >= 1800000) { lastList = Date.now(); await saveWaitList(); }
    if (mins - lastReport >= 15) { lastReport = mins; await saveNames(); const s = parser.stats(); say(`checked ${s.leads}, passed ${s.hardpass}, rejected ${s.reject}, "could not tell" share ${s.unknownShare}`); }
  }
  for (let i = 0; i < 40 && !exited; i++) await sleep(3000);   // up to 2 min to finish saving after SIGINT
  if (!exited) killAll();
  tick(); await progress(); await saveNames();
  try {
    if (MODE !== 'aitest' && fs.existsSync(rqFile)) {
      const w = await supabase.from('runtime_state').upsert({ key: RQ_KEY, value_json: JSON.parse(fs.readFileSync(rqFile, 'utf8')) }, { onConflict: 'key' });
      if (w.error) throw new Error(w.error.message);
    }
  } catch (e) { say('could not save the could-not-check memory: ' + String(e.message).slice(0, 120)); }
  const text = fs.readFileSync(logFile, 'utf8');
  // counts-only digest of EVERYTHING the filter printed (hard + AI stages), saved in the private database only
  try {
    const tally = {}; const errs = [];
    for (const line of text.split('\n')) {
      const m = line.match(/STAGE\s+(\S+)\s+(PASS|REJECT|HARDPASS|UNSURE|INSUFFICIENT|REVISIT|SKIP|ERROR|FAIL)/);
      if (m) { const k = m[1] + ' ' + m[2]; tally[k] = (tally[k] || 0) + 1; }
      if (/Fatal|Unhandled|ECONN|ENOTFOUND|login|401|403|429|usage limit|rate limit|not found|failed|timeout|Playwright|chromium/i.test(line) && errs.length < 25 && !/STAGE/.test(line)) errs.push(line.trim().slice(0, 200));
    }
    const proof = {}; for (const m of text.matchAll(/\[PROOF\] (.*)/g)) { const k = m[1].replace(/\s+/g, ' ').slice(0, 60); proof[k] = (proof[k] || 0) + 1; }
    const retry = {}; for (const m of text.matchAll(/could not check: (.*)/g)) { const k = m[1].replace(/https?:\S+/g, '<url>').replace(/UC[\w-]{22}/g, 'UC..').slice(0, 160); retry[k] = (retry[k] || 0) + 1; }
    const pi = text.split('\n'); const at = pi.findIndex(l => /Personalization summary/.test(l));
    const persona = at >= 0 ? pi.slice(at, at + 16).map(l => l.trim().slice(0, 160)).filter(Boolean) : [];
    const sections = (text.match(/^.*(AI filter|aiAutoRun|AI session|ai-filter|Stage 4|\[ai\]).*$/gim) || []).slice(0, 12).map(l => l.trim().slice(0, 200));
    await supabase.from('runtime_state').upsert({ key: (process.env.CLOUD_KEY_PREFIX || 'cloudrun') + ':digest', value_json: { retry, at: new Date().toISOString(), lines: text.split('\n').length, tally, errs, sections, proof, persona, tail: exited && exited.c ? pi.filter(l => l.trim()).slice(-8).map(l => l.trim().slice(0, 200)) : [] } }, { onConflict: 'key' });
  } catch { /* the digest is a bonus */ }
  const s = parser.stats();
  say(`round ended: checked ${s.leads}, passed ${s.hardpass}, rejected ${s.reject}, set aside ${s.insufficient + s.back}, key switches ${s.keySwitch}, exit ${exited && exited.c}`);

  if (blocked) {
    // Nothing from a blocked round is recorded as done; the alarm fires within ~60 checks of a bad stretch.
    out('blocked', 'yes'); console.log('::error::YouTube blocked this round. The filter was stopped.'); return finish(3);
  }
  if (/already in progress|already running|still running/i.test(text) && s.leads === 0) { say('another copy (the laptop?) holds the lease; waiting'); out('more', 'wait'); return finish(0); }

  if (MODE === 'aitest') { say(`websites that did not open, left for the laptop: ${parkedNow()}`); out('more', 'no'); return finish(0); }

  if (MODE === 'lines') {
    // straight on while lines are being written; nothing written (all waiting for the laptop, limit used up, none left) = look again later
    for (const l of (text.split(/Personalization summary/)[1] || '').split('\n').slice(1, 7)) if (l.trim()) say(l.trim().slice(0, 160));
    const saved = Number((text.match(/saved: ready (\d+)/) || [])[1] || 0);
    say(`lines written this round: ${saved}`);
    out('more', (await stopRequested(supabase)) ? 'no' : saved > 0 && exited && !exited.c ? 'yes' : 'wait');
    return finish(0);
  }

  if (MODE === 'recheck') {
    let passedNow = [];
    try { passedNow = JSON.parse(fs.readFileSync(survivors, 'utf8')).map(x => x.channelId); } catch { /* none saved */ }
    say(`done-list now holds ${await saveDone(supabase, recheckState.done, passedNow)} leads`);
    const left = (await buildRemaining(supabase)).rest.length;
    say(`still to check: ${left}`);
    // Another round only if this one actually finished something. Leads that can never finish (22 Dec 2026: dead channels did this) must
    // not keep the chain going for ever: no progress + keys spent = wait for the reset, no progress otherwise = stop.
    let more = 'no';
    if (left > 0) more = left < recheckState.before ? 'yes' : ((await quotaSpent(supabase)) ? 'wait' : 'no');
    if (left > 0 && more === 'no') say(`stopping: ${left} lead(s) could not be finished this round (run the filter again later to retry them)`);
    out('more', more);
    return finish(0);
  }

  if (REMOTE_SPOKEN) {
    const l = await supabase.from('runtime_state').select('value_json').eq('key', 'cloudrun:lang').maybeSingle();
    const v = l.data && l.data.value_json; if (v) say(`spoken-language check: laptop answered ${v.answered}, skipped (laptop off) ${v.skipped}`);
  }
  if (AI_ONLY) {
    if (await stopRequested(supabase)) { say('stop requested; chain ends'); out('more', 'no'); return finish(0); }
    const after = await waitingPass();
    say(`leads still waiting for the AI filter: ${after} (this round: ${passBefore - after} fewer)`);
    // only the LAST AI run of the round counts: the small leftovers run at the start also says "Nothing more" (22 Dec 2026: it ended the chain)
    const lastRun = (text.match(/AI filter, until the limit:.*/g) || []).pop() || '';
    const nothingLeft = after === 0 || /Nothing more could be settled/.test(lastRun);
    out('more', nothingLeft ? 'no' : (after < passBefore ? 'yes' : 'wait'));
    return finish(0);
  }
  // pipeline mode: the leads themselves are the progress (processed ones leave leads_1_scraped)
  if (SKIP_SPOKEN && before) {
    const after = await passIds(supabase); const fresh = [...after].filter(id => !before.has(id));
    // added inside the database, so the list itself is not downloaded
    const w = await supabase.rpc('state_add_ids', { p_key: 'lang:unchecked', p_ids: fresh, p_extra: { updatedAt: new Date().toISOString(), note: 'passed the hard filter in the cloud WITHOUT the spoken-language check' } });
    if (w.error) throw new Error('could not save the unchecked list: ' + w.error.message);
    say(`passed without the spoken-language check this round: ${fresh.length} (list holds ${w.data})`);
  }
  if (await stopRequested(supabase)) { say('stop requested; chain ends'); out('more', 'no'); return finish(0); }
  const left = await waitingRaw(supabase);
  say(`raw leads still waiting: ${left === null ? 'unknown' : left}`);
  if (left === 0) { out('more', 'no'); return finish(0); }   // a count that failed (null) is not an empty list
  if (reserveHit || await quotaSpent(supabase)) { say('the YouTube allowance for today is used; waiting for the reset'); out('more', 'wait'); return finish(0); }
  out('more', s.leads > 0 ? 'yes' : 'wait');
  finish(0);
})().catch((e) => { console.log('::error::' + String(e && e.message || e).slice(0, 300)); finish(1); });
