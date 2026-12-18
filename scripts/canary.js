'use strict';
// The 200-lead test. Same leads, same rules, but run from GitHub. Nothing is written to the lead tables (dry run).
// The laptop's own answers for these leads were saved earlier in Supabase (runtime_state 'cloudtest:ref', made by
// cloud-filter/laptop/build_canary_ref.js). This compares the cloud's answers with the laptop's and prints COUNTS ONLY.
//   node scripts/canary.js
// Verdict (printed at the end):
//   GOOD  = agreement >= 95%, and "laptop rejected, cloud passed" <= 3% of the rejected ones, and "could not tell" share 25-55%.
//   Anything else = do not trust the cloud yet.
const fs = require('fs');
const path = require('path');
const { spawn, spawnSync } = require('child_process');
const { LogParser, blockAlarm } = require('../lib/logparse');

const CODE = path.resolve(process.env.CODE_DIR || 'code');
const WORK = path.resolve('work'); fs.mkdirSync(WORK, { recursive: true });
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const say = (m) => console.log(`[${new Date().toISOString().slice(11, 19)}] ${m}`);

(async () => {
  const { getSupabase } = require(path.join(CODE, 'src', 'supabaseClient'));
  const supabase = getSupabase();
  const pr = spawnSync('node', [path.join(__dirname, 'probe_youtube.js')], { encoding: 'utf8' });
  process.stdout.write(pr.stdout || '');
  // the (public) job log cannot always be read back, so the counts-only probe answer is also saved in the private database
  await supabase.from('runtime_state').upsert({ key: 'cloudtest:probe', value_json: { at: new Date().toISOString(), exit: pr.status, text: String(pr.stdout || '').slice(0, 600), err: String(pr.stderr || '').slice(0, 300) } }, { onConflict: 'key' });
  // MEASURE mode (default): a failed probe does not stop the test, because the point is to MEASURE how bad the block is on real leads.
  const MEASURE = process.env.MEASURE !== '0';
  if (pr.status !== 0 && !MEASURE) process.exit(3);
  const ref = await supabase.from('runtime_state').select('value_json').eq('key', 'cloudtest:ref').maybeSingle();
  if (ref.error || !ref.data) throw new Error('no reference answers found (run build_canary_ref.js on the laptop first)');
  const { pass = [], reject = [] } = ref.data.value_json;
  say(`reference: laptop passed ${pass.length}, laptop rejected ${reject.length}`);

  const input = path.join(WORK, 'canary-input.json'), survivors = path.join(WORK, 'canary-survivors.json'), logFile = path.join(WORK, 'canary.log');
  fs.writeFileSync(input, JSON.stringify([...pass, ...reject].map(channelId => ({ channelId, priorOutcome: 'canary' }))));
  const fd = fs.openSync(logFile, 'w');
  const child = spawn('node', ['scripts/recycleRefilterHard.js', '--dry-run', '--no-resume', `--input=${input}`, `--survivors-out=${survivors}`],
    { cwd: CODE, env: { ...process.env, HARD_RECHECK_PRUNE: '1', SPOKEN_ADAPTIVE: '1', FORCE_COLOR: '0' }, stdio: ['ignore', fd, fd] });
  let exited = false; child.on('exit', () => { exited = true; });
  const parser = new LogParser(); let pos = 0, blocked = null; const t0 = Date.now();
  const tick = () => { const st = fs.statSync(logFile); if (st.size > pos) { const f = fs.openSync(logFile, 'r'); const b = Buffer.alloc(st.size - pos); fs.readSync(f, b, 0, b.length, pos); fs.closeSync(f); pos = st.size; parser.feed(b.toString('utf8')); } };
  while (!exited) {
    await sleep(20000); tick();
    const a = blockAlarm(parser, { minWindow: 40 });
    if (a.blocked && !MEASURE) { blocked = a.why; child.kill('SIGKILL'); break; }
    if (Date.now() - t0 > 90 * 60000) { child.kill('SIGKILL'); blocked = 'test took over 90 minutes'; break; }
  }
  await sleep(2000); tick();
  const s = parser.stats();
  say(`test run: checked ${s.leads}, passed ${s.hardpass}, "could not tell" share ${s.unknownShare}`);
  if (blocked) { console.log(`::error::STOPPED: ${blocked}. YouTube is treating this runner differently from the laptop.`); process.exit(3); }

  let cloudPass = new Set();
  try { cloudPass = new Set(JSON.parse(fs.readFileSync(survivors, 'utf8')).map(x => x.channelId)); } catch { /* none */ }
  const pp = pass.filter(id => cloudPass.has(id)).length;            // both passed
  const pr_ = pass.length - pp;                                      // laptop passed, cloud did not (cloud stricter or a lead drifted)
  const rr = reject.filter(id => !cloudPass.has(id)).length;         // both rejected
  const rp = reject.length - rr;                                     // laptop rejected, cloud PASSED  <- the dangerous direction
  const agree = (pp + rr) / Math.max(1, pass.length + reject.length);
  const danger = rp / Math.max(1, reject.length);
  const share = s.unknownShare;
  const good = pr.status === 0 && agree >= 0.95 && danger <= 0.03 && share >= 0.25 && share <= 0.55;
  let diag = [];
  try { diag = fs.readFileSync(logFile, 'utf8').split('\n').filter(l => /Fatal|Error|error|failed|Another|missing|not found|lease|lock|exit/i.test(l) && !/Processing Channel/.test(l)).slice(0, 6).map(l => l.slice(0, 200)); } catch { /* no log */ }
  const result = { diag, at: new Date().toISOString(), probeExit: pr.status, alarm: blockAlarm(parser, { minWindow: 40 }).blocked, pass: pass.length, reject: reject.length, bothPassed: pp, bothRejected: rr, cloudStricter: pr_, cloudMissedReject: rp, agree: Number(agree.toFixed(3)), danger: Number(danger.toFixed(3)), unknownShare: share, good };
  await supabase.from('runtime_state').upsert({ key: 'cloudtest:result', value_json: result }, { onConflict: 'key' });
  console.log('RESULT ' + JSON.stringify(result));
  console.log(good ? 'VERDICT: GOOD - the cloud answers like the laptop.' : 'VERDICT: NOT GOOD - do not move the filter to the cloud yet.');
  process.exit(good ? 0 : 5);
})().catch((e) => { console.log('::error::' + String(e && e.message || e).slice(0, 300)); process.exit(1); });
