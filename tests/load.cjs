// Charge HTTP locale limitée : compte les réponses et les événements observés via Socket.IO.
const { io } = require('../frontend/node_modules/socket.io-client');
const { performance } = require('node:perf_hooks');
const base = process.env.API_URL || 'http://localhost:3000';
const rate = Number(process.env.RATE || 833);
const seconds = Number(process.env.SECONDS || 10);
const concurrency = Number(process.env.CONCURRENCY || 100);
if (![rate, seconds, concurrency].every(Number.isInteger) || rate < 1 || rate > 2000 || seconds < 1 || seconds > 60 || concurrency < 1 || concurrency > 300) throw Error('RATE 1–2000, SECONDS 1–60, CONCURRENCY 1–300');
const source = `charge-${Date.now()}`;
const socket = io(base, { reconnection: false });
const observed = new Map(), accepted = new Set();
let attempted = 0, failed = 0, other = 0;
const sleep = ms => new Promise(r => setTimeout(r, ms));
async function main() {
  await Promise.race([new Promise((resolve, reject) => { socket.once('connect', resolve); socket.once('connect_error', reject); }), sleep(5000).then(() => { throw Error('Connexion Socket.IO impossible'); })]);
  socket.on('update', ({ event }) => { if (event.source === source) observed.set(event.id, Date.now() - Date.parse(event.timestamp)); });
  const start = performance.now(), total = rate * seconds; let next = 0, lastStart = start;
  async function worker() {
    while (true) {
      const n = next++; if (n >= total) return;
      const planned = start + n * 1000 / rate;
      if (planned > performance.now()) await sleep(planned - performance.now());
      lastStart = performance.now(); attempted++;
      try {
        const response = await fetch(`${base}/events`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ source, value: 50, type: n % 2 ? 'CPU_USAGE' : 'MEMORY_USAGE' }), signal: AbortSignal.timeout(15000) });
        if (response.status !== 201) { failed++; continue; }
        const event = await response.json(); accepted.add(event.id);
      } catch { failed++; }
    }
  }
  await Promise.all(Array.from({ length: concurrency }, worker));
  const sendingEnd = performance.now();
  for (let i = 0; i < 60 && [...accepted].some(id => !observed.has(id)); i++) await sleep(500);
  const matched = [...accepted].filter(id => observed.has(id));
  other = [...observed.keys()].filter(id => !accepted.has(id)).length;
  const latency = matched.map(id => observed.get(id)).sort((a,b) => a-b);
  const percentile = p => latency.length ? latency[Math.min(latency.length-1, Math.ceil(latency.length*p)-1)] : null;
  const result = { source, requestedRatePerSecond: rate, requestedDurationSeconds: seconds, concurrency, attempted, accepted: accepted.size, failedOrTimedOut: failed, observedAccepted: matched.length, acceptedNotObserved: accepted.size-matched.length, observedWithoutAcceptedResponse: other, timeToStartAllSeconds: +((lastStart-start)/1000).toFixed(2), timeToFinishRequestsSeconds: +((sendingEnd-start)/1000).toFixed(2), achievedStartsPerSecond: +(attempted/Math.max((lastStart-start)/1000,0.001)).toFixed(1), latencyFromApiTimestampToObserverMs: { p50: percentile(.5), p95: percentile(.95), max: latency.at(-1) ?? null }, note: 'La latence utilise les horloges API et client ; observé signifie reçu par ce client Socket.IO, pas rendu dans le navigateur. Les erreurs ou délais HTTP peuvent masquer une publication Kafka réussie.' };
  console.log(JSON.stringify(result, null, 2));
  socket.disconnect();
}
main().catch(e => { console.error(e); socket.disconnect(); process.exitCode = 1; });
