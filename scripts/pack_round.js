'use strict';
// One round over a sealed pack of leads: a throwaway database on this machine, the normal AI filter against it, then everything
// goes back on the pack's private shelf (sealed) and the next round starts.   node scripts/pack_round.js
// This log is public: COUNTS ONLY. The filter's own text, ids, names and addresses never reach it.
// There is no other database in this job: no Supabase address or key is given to it, and it refuses to run if one is.
const fs = require('fs'), path = require('path'), crypto = require('crypto'), http = require('http');
const { spawn, spawnSync } = require('child_process');
const box = require('../lib/box'), rel = require('../lib/rel');

const NAME = process.env.PACK_NAME, KEY = process.env.PACK_KEY, CODE = path.resolve(process.env.CODE_DIR || 'code'), DATA = path.join(CODE, 'data');
const WORK = path.resolve('work'), BUDGET_MIN = Number(process.env.BUDGET_MIN || 320), SAVE_MIN = Number(process.env.SAVE_MIN || 10);
const DB_IMAGE = process.env.DB_IMAGE || 'postgres:18', PG = 5433, REST = 5434, PORT = 5430;
const PLACES = ['leads_3_ai_pass', 'leads_3_ai_pass_on_hold', 'no_contact_info', 'out_rejected', 'retry_later', 'out_not_enough_info', 'out_company', 'out_error', 'out_no_email_found', 'editor_personal', 'leads_4_contacted'];
const PART_OF = ['all_channels_seen', 'recycle_refilter_ai', 'lead_websites', 'lead_email_checks', 'leads_2_hard_pass'];
// files that are not worth keeping between rounds (pictures of leads still being judged are made again)
const SKIP = /^(filter-handoff\/(img|offer-precheck)|telemetry\.ndjson|filter-handoff\/batch-cache|stop\.request)|\.tmp$/;
fs.mkdirSync(WORK, { recursive: true });
const say = (m) => console.log(`[${new Date().toISOString().slice(11, 19)}] ${m}`);
const out = (k, v) => { if (process.env.GITHUB_OUTPUT) fs.appendFileSync(process.env.GITHUB_OUTPUT, `${k}=${v}\n`); };
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
function run(cmd, args, opt = {}) {
  const r = spawnSync(cmd, args, { maxBuffer: 1 << 30, ...opt });
  if (r.status !== 0) throw new Error(`${cmd} ${args[0]} ${opt.what || ''} failed (${r.status})`);   // never the program's text: it can hold a row
  return r.stdout;
}
const psql = (sql, db = 'leads') => run('docker', ['exec', '-i', 'packdb', 'psql', '-U', 'postgres', '-d', db, '-At', '-q', '-v', 'ON_ERROR_STOP=1', '-f', '-'], { input: sql, what: 'sql' }).toString('utf8');
const quoted = (o) => { let tag; const s = JSON.stringify(o); do tag = `$j${crypto.randomBytes(6).toString('hex')}$`; while (s.includes(tag)); return tag + s + tag; };
const readJson = (f, d) => { try { return JSON.parse(fs.readFileSync(f, 'utf8')); } catch { return d; } };

async function startDatabase(start) {
  for (let t = 1; ; t++) { const r = spawnSync('docker', ['pull', '-q', DB_IMAGE], { stdio: 'ignore' }); if (r.status === 0) break; if (t >= 5) throw new Error('the database program could not be downloaded'); await sleep(20000); }
  run('docker', ['run', '-d', '--name', 'packdb', '-e', 'POSTGRES_HOST_AUTH_METHOD=trust', '-p', `127.0.0.1:${PG}:5432`, '--shm-size=256m', DB_IMAGE]);
  // the image starts a helper server first and then the real one: wait for the one that listens on the network address
  for (let t = 0; ; t++) { const r = spawnSync('docker', ['exec', 'packdb', 'pg_isready', '-h', '127.0.0.1', '-U', 'postgres'], { stdio: 'ignore' }); if (r.status === 0) break; if (t > 60) throw new Error('the database did not start'); await sleep(2000); }
  psql(`create database leads;`, 'postgres');
  const { roles } = start;
  psql(`do $$ begin create role anon nologin; create role service_role nologin bypassrls; create role authenticator login noinherit; end $$; drop schema public cascade;`);
  if (start.dump) run('docker', ['exec', '-i', 'packdb', 'pg_restore', '-U', 'postgres', '-d', 'leads', '--no-owner', '--exit-on-error'], { input: start.dump, what: 'restore' });
  else {
    psql(start.schema);
    let sql = 'begin;\n';
    for (const [t, rows] of Object.entries(start.tables)) {
      if (!rows.length) continue;
      const cols = [...new Set(rows.flatMap(Object.keys))].map(c => `"${c}"`).join(',');
      sql += `insert into public.${t} (${cols}) overriding system value select ${cols} from json_populate_recordset(null::public.${t}, ${quoted(rows)}::json);\n`;
    }
    // new rows get ids far above the laptop's
    sql += `do $$ declare s record; begin for s in select schemaname, sequencename from pg_sequences where schemaname='public' loop perform setval(format('%I.%I', s.schemaname, s.sequencename), 50000000); end loop; end $$;\ncommit;`;
    psql(sql);
  }
  psql(roles);
  psql(`delete from public.runtime_state where key like 'lock:%' or key in ('stop_flag','pause_flag'); analyze;`);
}

function startDoor() {   // the same door as on the laptop (local-db/serve.js): /rest/v1/... -> PostgREST
  const secret = crypto.randomBytes(48).toString('base64url');
  const b = (o) => Buffer.from(JSON.stringify(o)).toString('base64url'), h = `${b({ alg: 'HS256', typ: 'JWT' })}.${b({ role: 'service_role', iss: 'pack' })}`;
  const key = `${h}.${crypto.createHmac('sha256', secret).update(h).digest('base64url')}`;
  const env = { PATH: process.env.PATH, PGRST_DB_URI: `postgres://authenticator@127.0.0.1:${PG}/leads`, PGRST_DB_SCHEMAS: 'public', PGRST_DB_ANON_ROLE: 'anon', PGRST_JWT_SECRET: secret, PGRST_SERVER_HOST: '127.0.0.1', PGRST_SERVER_PORT: String(REST), PGRST_DB_MAX_ROWS: '1000', PGRST_DB_POOL: '20', PGRST_LOG_LEVEL: 'crit', PGRST_OPENAPI_MODE: 'ignore-privileges' };
  let stopping = false, p; const up = () => { p = spawn(path.resolve('bin/postgrest'), [], { env, stdio: 'ignore' }); p.on('exit', () => { if (!stopping) setTimeout(up, 2000); }); }; up();
  const agent = new http.Agent({ keepAlive: true, maxSockets: 40 });
  const srv = http.createServer((q, a) => {
    if (!q.url.startsWith('/rest/v1')) { a.writeHead(404); q.resume(); return a.end('{}'); }
    const r = http.request({ host: '127.0.0.1', port: REST, method: q.method, path: q.url.slice(8) || '/', headers: { ...q.headers, host: `127.0.0.1:${REST}` }, agent }, (x) => { a.writeHead(x.statusCode, x.headers); x.pipe(a); });
    r.on('error', () => { if (!a.headersSent) a.writeHead(503, { 'content-type': 'application/json' }); a.end('{"message":"the database is starting, try again"}'); });
    a.on('close', () => { if (!a.writableFinished) r.destroy(); }); q.pipe(r);
  }).listen(PORT, '127.0.0.1');
  return { key, close: () => { stopping = true; try { p.kill('SIGKILL'); } catch { /* gone */ } srv.closeAllConnections(); srv.close(); } };
}

function keepFiles() {   // the filter's own notes (what was asked and answered, owners read, could-not-check memory, accepted list)
  const files = {};
  (function walk(dir, at) {
    for (const e of fs.existsSync(dir) ? fs.readdirSync(dir, { withFileTypes: true }) : []) {
      const p = at ? `${at}/${e.name}` : e.name; if (SKIP.test(p)) continue;
      if (e.isDirectory()) walk(path.join(dir, e.name), p); else try { files[p] = fs.readFileSync(path.join(dir, e.name), 'utf8'); } catch { /* being replaced: next save */ }
    }
  })(DATA, '');
  return files;
}
const ID_LIST = (ids) => `'{${ids.join(',')}}'::text[]`;
function counts(ids) {
  const c = {};
  const q = [...PLACES, 'leads_2_hard_pass'].map(t => `select '${t}', count(*) from public.${t} where "channelId" = any(${ID_LIST(ids)})`).join(' union all ');
  for (const l of psql(`${q} union all select 'spilled', count(*) from public.write_spill;`).trim().split('\n')) { const [t, n] = l.split('|'); if (Number(n)) c[t] = Number(n); }
  return c;
}
const triesOf = () => (readJson(path.join(DATA, 'retry-queue.json'), {}).ai) || {};
const waitingIds = (ids) => psql(`select "channelId" from public.leads_2_hard_pass where "channelId" = any(${ID_LIST(ids)});`).trim().split('\n').filter(Boolean);

let stamp = 0;
function save(R, S, extra = {}) {
  // files first, database second: a lead that is on the saved accepted list but not in the saved database cannot be told from a lost one
  const files = keepFiles(), dump = run('docker', ['exec', 'packdb', 'pg_dump', '-U', 'postgres', '-Fc', '-Z', '0', '-n', 'public', '--no-owner', 'leads'], { what: 'dump' });
  stamp = Math.max(stamp + 1, Math.floor(Date.now() / 1000));
  const put = (prefix, obj) => { const f = path.join(WORK, `${prefix}.bin`); fs.writeFileSync(f, box.sealJson(obj, KEY)); rel.upload(R, f, `${prefix}-${stamp}.bin`); return fs.statSync(f).size; };
  const size = put('state', { ids: S.ids, roles: S.roles, files, dump: dump.toString('base64') });
  const tables = {}; for (const t of [...PLACES, ...PART_OF, 'write_spill']) tables[t] = JSON.parse(psql(`select coalesce(json_agg(t),'[]') from public.${t} t${t === 'write_spill' ? '' : ` where t."channelId" = any(${ID_LIST(S.ids)})`};`));
  const keep = {}; for (const f of ['ownerNames.json', 'leadEmailChecks.json', 'emailVerifyResults.json', 'linkResearchCache.json', 'retry-queue.json', 'acceptedHistory.ndjson', 'filter-handoff/answers.jsonl']) if (files[f] !== undefined) keep[f] = files[f];
  put('results', { savedAt: new Date().toISOString(), ids: S.ids, tables, files: keep });
  const c = counts(S.ids), tries = triesOf(), wait = waitingIds(S.ids), parked = wait.filter(i => tries[i] && tries[i].tries >= 3).length;
  Object.assign(S.st, { total: S.ids.length, waiting: wait.length, leftForLaptop: parked, places: c, savedAt: new Date().toISOString(), round: S.round, ...extra });
  rel.setStatus(R, S.st);
  const now = rel.refresh(R);
  for (const p of ['state', 'results']) for (const a of rel.newest(now, p).slice(2)) rel.removeAsset(a);
  say(`saved (${(size / 1048576).toFixed(1)} MB sealed): decided ${S.ids.length - wait.length} of ${S.ids.length}, waiting ${wait.length}, of them left for the laptop ${parked} | ${JSON.stringify(c)}`);
  return { wait, parked };
}

(async () => {
  if (process.env.SUPABASE_URL || process.env.SUPABASE_SERVICE_ROLE_KEY) throw new Error('this job must not be given any other database');
  let R = rel.find(NAME); if (!R) { say('no such pack on the shelf: nothing to do'); return out('more', 'no'); }
  const st = rel.status(R);
  if (st.phase === 'finished' || st.phase === 'stop') { say(`this pack is ${st.phase === 'finished' ? 'finished' : 'stopped'}: nothing to do`); return out('more', 'no'); }
  if (process.env.CLAUDE_OK === 'no') { say('Claude cannot answer now (plan limit or token): trying again in 30 minutes'); rel.setStatus(R, { ...st, phase: 'waiting for the Claude limit', lookedAt: new Date().toISOString() }); return out('more', 'wait'); }

  const asset = rel.newest(R, 'state')[0] || rel.newest(R, 'pack')[0]; if (!asset) throw new Error('the pack is empty');
  const start = box.openJson(rel.download(asset), KEY); if (typeof start.dump === 'string') start.dump = Buffer.from(start.dump, 'base64');
  const S = { ids: start.ids, roles: start.roles, st, round: (st.round || 0) + 1 };
  if (!S.ids.every(i => /^UC[\w-]{22}$/.test(i))) throw new Error('bad id list');
  fs.mkdirSync(DATA, { recursive: true });
  for (const [f, v] of Object.entries(start.files)) { const p = path.join(DATA, f); fs.mkdirSync(path.dirname(p), { recursive: true }); fs.writeFileSync(p, typeof v === 'string' ? v : JSON.stringify(v)); }
  say(`round ${S.round}: ${asset.name.startsWith('state') ? 'going on from the last save' : 'first round'}, ${S.ids.length} leads in the pack`);
  await startDatabase(start); start.dump = null; start.tables = null;
  const door = startDoor(); let ok = false;
  for (let i = 0; i < 40 && !ok; i++) { await sleep(1500); try { const r = await fetch(`http://127.0.0.1:${PORT}/rest/v1/leads_2_hard_pass?select=id&limit=1`, { headers: { apikey: door.key, authorization: `Bearer ${door.key}` } }); ok = r.status === 200; } catch { /* not yet */ } }
  if (!ok) throw new Error('the database door did not open');

  // A lead gets three goes here. A fourth would make the filter believe the website itself is broken, so after three it is set aside:
  // it stays waiting, without a verdict, and the laptop finishes it.
  const rq = path.join(DATA, 'retry-queue.json'), mem = readJson(rq, {}), before = JSON.stringify(mem.ai || {});
  for (const e of Object.values(mem.ai || {})) if (e.tries >= 3) e.at = '9999-01-01T00:00:00.000Z';
  if (mem.ai) fs.writeFileSync(rq, JSON.stringify(mem));
  const w0 = waitingIds(S.ids), t0ries = triesOf(), todo0 = w0.filter(i => !(t0ries[i] && t0ries[i].tries >= 3)).length;
  say(`waiting ${w0.length}, to do here ${todo0}`);
  if (!todo0) { save(R, S, { phase: 'finished', finishedAt: new Date().toISOString() }); door.close(); return out('more', 'no'); }

  const stopFile = path.join(WORK, 'stop.request'), logFile = path.join(WORK, 'filter.log'), idsFile = path.join(WORK, 'ids.json');
  fs.rmSync(stopFile, { force: true }); fs.writeFileSync(idsFile, JSON.stringify(S.ids));
  const env = { ...process.env, SUPABASE_URL: `http://127.0.0.1:${PORT}`, SUPABASE_SERVICE_ROLE_KEY: door.key, FILTER_ONLY_IDS: idsFile, PLATFORM_SEARCH: 'false',
    HARDFILTER_SPOKEN_LANG: 'false',   // done on the laptop in the first filter; YouTube does not show it to this machine
    DB_METER: '0', STOP_REQUEST_PATH: stopFile, FORCE_COLOR: '0',
    RETRY_RUN_STARTED: new Date().toISOString() };   // a lead that could not be opened gets ONE go per round (without this each pass counts as a new run)
  for (const k of ['PACK_KEY', 'GH_TOKEN', 'GITHUB_TOKEN', 'GITHUB_OUTPUT', 'GITHUB_ENV', 'CLOUD_SPOKEN', 'CLOUD_PROOF', 'FILTER_SPLIT']) delete env[k];
  const fd = fs.openSync(logFile, 'w'), child = spawn('node', ['scripts/aiAutoRun.js', '--until-limit'], { cwd: CODE, env, stdio: ['ignore', fd, fd], detached: true });
  let exited = null; child.on('exit', (c) => { exited = { c }; });
  const killAll = () => { try { process.kill(-child.pid, 'SIGKILL'); } catch { /* gone */ } };
  const t0 = Date.now(); let saved = Date.now(), stopAt = 0, saveErrors = 0;
  rel.setStatus(R, { ...S.st, phase: 'running', round: S.round, startedAt: new Date().toISOString() }); S.st.phase = 'running';
  while (!exited) {
    await sleep(5000);
    const mins = (Date.now() - t0) / 60000;
    if (!stopAt && mins >= BUDGET_MIN) { stopAt = Date.now(); fs.writeFileSync(stopFile, 'time'); say('time is up for this round: the filter finishes what it holds'); }
    if (stopAt && Date.now() - stopAt > 900000) { say('it did not finish in 15 minutes: stopped (unfinished leads stay waiting)'); killAll(); await sleep(3000); break; }
    if (!exited && Date.now() - saved > SAVE_MIN * 60000) {
      saved = Date.now();
      try { save(R, S); saveErrors = 0; if (!stopAt && rel.status(rel.refresh(R)).phase === 'stop') { stopAt = Date.now(); S.stop = true; fs.writeFileSync(stopFile, 'asked'); say('a stop was asked for'); } }
      catch (e) { say(`this save did not work (${String(e.message).slice(0, 100)}), next one in ${SAVE_MIN} minutes`); if (++saveErrors >= 6 && !stopAt) { stopAt = Date.now(); fs.writeFileSync(stopFile, 'saves'); } }
    }
  }
  killAll(); await sleep(1500);   // leftovers of the filter (browsers) must not write any more
  fs.closeSync(fd);
  const text = fs.readFileSync(logFile, 'utf8'), last = (text.match(/AI filter, until the limit:.*/g) || []).pop() || '';
  const limit = /plan limit reached|limit reached|usage limit|Claude stopped answering/i.test(last), quota = /Quota (exhausted|stop)|PAUSED \(quota\)|keys are exhausted/i.test(text.slice(-40000));
  // most of what was tried could not be opened = this machine's connection, not the leads: nobody loses a go
  const w1 = waitingIds(S.ids), decided = w0.length - w1.length, t1 = triesOf(), was = JSON.parse(before);
  const failed = w1.filter(i => t1[i] && t1[i].tries > ((was[i] || {}).tries || 0)).length;
  const badNet = failed >= 20 && failed > decided * 4;
  if (badNet) { const m = readJson(rq, {}); m.ai = was; fs.writeFileSync(rq, JSON.stringify(m)); }
  const t2 = badNet ? was : t1, todo = w1.filter(i => !(t2[i] && t2[i].tries >= 3)).length;
  const idle = decided > 0 || failed > 0 || limit || quota ? 0 : (st.idle || 0) + 1;
  // the filter's own text, sealed, for checking by hand on the laptop
  try { const f = path.join(WORK, 'log.bin'); fs.writeFileSync(f, box.seal(Buffer.from(text), KEY)); rel.upload(R, f, `log-${S.round}.bin`); } catch { say('the round\'s own text was not kept'); }
  say(`round ${S.round} ended after ${Math.round((Date.now() - t0) / 60000)} min: decided ${decided}, could not be checked ${failed}${badNet ? ' (bad connection: not counted)' : ''}, exit ${exited && exited.c}${limit ? ', Claude limit' : ''}${quota ? ', YouTube allowance used up' : ''}`);
  const finished = todo === 0 || idle >= 4, more = S.stop ? 'no' : finished ? 'no' : (limit || quota || badNet || !(decided + failed)) ? 'wait' : 'yes';
  save(R, S, { phase: S.stop ? 'stop' : finished ? 'finished' : limit ? 'waiting for the Claude limit' : quota ? 'waiting for the YouTube allowance' : 'between rounds', idle, fails: 0, ...(finished ? { finishedAt: new Date().toISOString() } : {}) });
  door.close(); say(finished ? 'the pack is finished' : `still to do here: ${todo}; next round: ${more}`);
  out('more', more);
})().then(() => process.exit(0)).catch((e) => {
  console.log(`::error::${String((e && e.message) || e).slice(0, 200)}`);
  try { const R = rel.find(NAME), s = rel.status(R), fails = (s.fails || 0) + 1; rel.setStatus(R, { ...s, fails, phase: 'a round broke' }); out('more', fails >= 5 ? 'no' : 'wait'); } catch { /* the 2-hourly start picks it up */ }
  process.exit(1);
});
