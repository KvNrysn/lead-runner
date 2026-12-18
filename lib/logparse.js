'use strict';
// Reads the filter's console text (never printed anywhere) and turns it into counts and per-lead verdicts.
// Only counts ever leave the job. Lead ids / names stay inside this process.

const LEAD_RE = /Processing Channel:\s+(UC[\w-]{20,})/;
const STAGE_RE = /STAGE\s+([0-9]+(?:\.[0-9]+)?[a-z]?)\s+(PASS|REJECT|HARDPASS|INSUFFICIENT|BACK|TEMP|EMAIL|REVISIT|RUNNING)\b\s*:?\s*(.*)/;

/** Feed text in any chunking; call .verdicts() / .stats() at any time. */
class LogParser {
  constructor() {
    this.buf = '';
    this.cur = null;
    this.byLead = new Map();      // channelId -> 'pass' | 'reject:<stage>' | 'insufficient:<stage>' | 'back:<stage>' | 'open'
    this.s = { leads: 0, hardpass: 0, reject: 0, insufficient: 0, back: 0, spokenOk: 0, spokenUnknown: 0, spokenReject: 0, keySwitch: 0, ytBlock: 0, paused: 0 };
    this.recentSpoken = [];       // last N spoken-language outcomes: 1 = "could not tell (kept)", 0 = a real answer
  }
  feed(text) {
    this.buf += text;
    let i;
    while ((i = this.buf.indexOf('\n')) >= 0) { this.line(this.buf.slice(0, i)); this.buf = this.buf.slice(i + 1); }
  }
  line(l) {
    if (l.includes('[YT-BLOCK]')) this.s.ytBlock++;
    if (l.includes('KEY SWITCHED')) this.s.keySwitch++;
    if (/PAUSED|ALL_KEYS_EXHAUSTED/.test(l)) this.s.paused++;
    let m = l.match(LEAD_RE);
    if (m) { this.cur = m[1]; this.s.leads++; this.byLead.set(this.cur, 'open'); return; }
    m = l.match(STAGE_RE);
    if (!m || !this.cur) return;
    const [, stage, word, rest] = m;
    if (stage === '2.8') {
      if (word === 'PASS' && /not determinable/i.test(rest)) { this.s.spokenUnknown++; this.note(1); }
      else if (word === 'PASS') { this.s.spokenOk++; this.note(0); }
      else if (word === 'REJECT') { this.s.spokenReject++; this.note(0); }
    }
    if (word === 'HARDPASS') { this.s.hardpass++; this.byLead.set(this.cur, 'pass'); }
    else if (word === 'REJECT') { this.s.reject++; this.byLead.set(this.cur, 'reject:' + stage); }
    else if (word === 'INSUFFICIENT') { this.s.insufficient++; this.byLead.set(this.cur, 'insufficient:' + stage); }
    else if (word === 'BACK') { this.s.back++; this.byLead.set(this.cur, 'back:' + stage); }
  }
  note(v) { this.recentSpoken.push(v); if (this.recentSpoken.length > 80) this.recentSpoken.shift(); }
  /** Share of the last spoken-language checks that could not tell. Normal on the laptop is about 0.38. */
  unknownShare() { return this.recentSpoken.length ? this.recentSpoken.reduce((a, b) => a + b, 0) / this.recentSpoken.length : 0; }
  verdicts() { return this.byLead; }
  stats() { return { ...this.s, unknownShare: Number(this.unknownShare().toFixed(2)), window: this.recentSpoken.length }; }
}

/**
 * The block alarm. YouTube answering "go away" must never turn into passed leads.
 * Laptop baseline: 38% of leads honestly have no captions to read ("could not tell"). A block makes it ~100%.
 * Trips when, over the last 60+ spoken-language checks, more than `max` could not tell. Or on any [YT-BLOCK] line.
 */
function blockAlarm(p, { max = 0.62, minWindow = 60 } = {}) {
  const st = p.stats();
  if (st.ytBlock > 0) return { blocked: true, why: 'the filter reported YouTube throttling' };
  if (st.window >= minWindow && st.unknownShare > max) return { blocked: true, why: `${Math.round(st.unknownShare * 100)}% of spoken-language checks could not tell (normal is about 38%)` };
  return { blocked: false };
}

module.exports = { LogParser, blockAlarm };
