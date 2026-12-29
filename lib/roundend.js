'use strict';
// What a round means for the leads it could not check, and whether the pack is done.  No reading or writing here, so it can be tested.
//   A lead gets three goes; after that it is set aside for the laptop.
//   "Bad connection" (nobody loses a go) is believed only when leads that never failed before fail in bulk. The same leads failing again
//   say something about their websites, not about this machine: that counts, so a pack with only unopenable leads left ends by itself
//   (29 Dec 2026: 290 such leads went round seven times, because every round looked like a bad connection).
const GOES = 3;
/** w0/w1: waiting before/after; was/now: the retry memory before/after ({id:{tries}}); seen: {id:true} failed in any earlier round. */
function roundEnd({ w0, w1, was = {}, now = {}, seen = {}, limit = false, quota = false, idle = 0 }) {
  const tries = (m, i) => (m[i] || {}).tries || 0;
  const failedIds = w1.filter(i => tries(now, i) > tries(was, i)), decided = w0.length - w1.length, failed = failedIds.length;
  const fresh = failedIds.filter(i => !seen[i] && !tries(was, i)).length;
  const badNet = fresh >= 20 && failed > decided * 4 && fresh * 2 > failed;
  const count = badNet ? was : now, todo = w1.filter(i => tries(count, i) < GOES).length;
  const nextIdle = decided > 0 || failed > 0 || limit || quota ? 0 : idle + 1, finished = todo === 0 || nextIdle >= 4;
  return { decided, failed, badNet, todo, idle: nextIdle, finished, more: finished ? 'no' : (limit || quota || badNet || !(decided + failed)) ? 'wait' : 'yes',
    seen: { ...seen, ...Object.fromEntries(failedIds.map(i => [i, true])) } };
}
module.exports = { roundEnd, GOES };
