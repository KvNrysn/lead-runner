'use strict';
const test = require('node:test'), assert = require('node:assert'); const { roundEnd } = require('../lib/roundend');
const ids = (n, p = 'a') => Array.from({ length: n }, (_, i) => p + i);
/** Plays rounds until the pack ends. outcome(id, round) -> 'done' | 'fail' | undefined (not reached) */
function play(all, outcome, { max = 60, mem = {}, seen = {}, flags = () => ({}) } = {}) {
  let wait = all, idle = 0; const hist = [];
  for (let r = 1; r <= max; r++) {
    const w0 = wait, was = JSON.parse(JSON.stringify(mem)), now = JSON.parse(JSON.stringify(mem)), w1 = [];
    for (const i of w0) { const o = ((mem[i] || {}).tries || 0) >= 3 ? undefined : outcome(i, r); if (o === 'done') continue; w1.push(i); if (o === 'fail') now[i] = { tries: ((now[i] || {}).tries || 0) + 1 }; }
    const e = roundEnd({ w0, w1, was, now, seen, idle, ...flags(r) }); mem = e.badNet ? was : now; seen = e.seen; idle = e.idle; wait = w1; hist.push(e);
    if (e.finished) return { rounds: r, wait, mem, hist };
  }
  return { rounds: Infinity, wait, mem, hist };
}
test('the 29 December case: 290 unopenable leads, a few decided each round: ends, with everyone left for the laptop', () => {
  const all = ids(290), r = play(all, (i, n) => (Number(i.slice(1)) === n ? 'done' : 'fail'));
  assert.ok(r.rounds <= 4, `took ${r.rounds} rounds`); assert.ok(r.wait.every(i => r.mem[i].tries === 3));
});
test('the same case picked up from an old save (goes already counted for some, no memory of who failed)', () => {
  const all = ids(327), mem = Object.fromEntries(all.slice(0, 46).map(i => [i, { tries: 3 }])); for (const i of all.slice(46, 200)) mem[i] = { tries: 2 };
  assert.ok(play(all, () => 'fail', { mem }).rounds <= 4);
});
test('a connection that is down for one round costs nobody a go', () => {
  const r = play(ids(200), (i, n) => (n === 1 ? 'fail' : 'done')); assert.equal(r.hist[0].badNet, true); assert.equal(r.hist[0].more, 'wait'); assert.equal(r.hist[0].todo, 200); assert.equal(r.wait.length, 0);
});
test('a normal round (a third could not be checked) counts the goes and goes on', () => {
  const r = play(ids(150), (i, n) => (Number(i.slice(1)) % 3 ? 'done' : 'fail')); assert.equal(r.hist[0].badNet, false); assert.equal(r.hist[0].more, 'yes'); assert.equal(r.rounds, 3); assert.equal(r.wait.length, 50);
});
test('new leads still to come: unopenable ones are set aside, the rest is finished', () => {
  const r = play([...ids(60, 'x'), ...ids(400, 'b')], (i, n) => (i[0] === 'x' ? 'fail' : Number(i.slice(1)) < n * 100 ? 'done' : undefined)); assert.equal(r.wait.length, 60); assert.ok(r.rounds <= 5);
});
test('a Claude or YouTube limit never ends the pack and waits', () => {
  const r = play(ids(50), (i, n) => (n > 8 ? 'done' : undefined), { flags: (n) => ({ limit: n <= 4, quota: n > 4 && n <= 8 }) }); assert.equal(r.rounds, 9); assert.equal(r.hist[0].more, 'wait'); assert.equal(r.wait.length, 0);
});
test('nothing happens at all: ends after four idle rounds', () => assert.equal(play(ids(5), () => undefined).rounds, 4));
