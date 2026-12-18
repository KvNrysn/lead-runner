'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { LogParser, blockAlarm } = require('../lib/logparse');

// Fake ids and names, same line shapes as the real filter output.
const A = 'UC' + 'a'.repeat(22), B = 'UC' + 'b'.repeat(22), C = 'UC' + 'c'.repeat(22);
const sample = `
   🔄 Processing Channel: ${A} (Fake One)
       ✅ STAGE 0    PASS: niche clear
       ✅ STAGE 2.8  PASS: spoken language ok (en)
       ✅ STAGE 3    PASS: score=2.0
       ✅ STAGE 3    HARDPASS: hard filters only — stopping before AI

   🔄 Processing Channel: ${B} (Fake Two)
       ✅ STAGE 2.8  PASS: spoken language not determinable (kept)
       ❌ STAGE 3    REJECT: combo: inactive channel, no business signals

   🔄 Processing Channel: ${C} (Fake Three)
       ⚠️  STAGE 2    INSUFFICIENT: no valid videos
`;

test('verdicts per lead', () => {
  const p = new LogParser(); p.feed(sample);
  assert.deepStrictEqual([...p.verdicts()], [[A, 'pass'], [B, 'reject:3'], [C, 'insufficient:2']]);
  assert.strictEqual(p.stats().leads, 3);
  assert.strictEqual(p.stats().spokenUnknown, 1);
});

test('works when text arrives in odd pieces', () => {
  const p = new LogParser();
  for (let i = 0; i < sample.length; i += 7) p.feed(sample.slice(i, i + 7));
  assert.strictEqual(p.verdicts().get(A), 'pass');
});

test('block alarm: normal share is fine, a wall of "could not tell" trips it', () => {
  const ok = new LogParser();
  for (let i = 0; i < 100; i++) ok.note(i % 100 < 38 ? 1 : 0);
  assert.strictEqual(blockAlarm(ok).blocked, false);
  const bad = new LogParser();
  for (let i = 0; i < 100; i++) bad.note(1);
  assert.strictEqual(blockAlarm(bad).blocked, true);
  const few = new LogParser(); for (let i = 0; i < 20; i++) few.note(1);
  assert.strictEqual(blockAlarm(few).blocked, false, 'too few checks to judge');
});

test('an explicit YT-BLOCK line trips the alarm at once', () => {
  const p = new LogParser(); p.feed('[YT-BLOCK] breaker tripped\n');
  assert.strictEqual(blockAlarm(p).blocked, true);
});
