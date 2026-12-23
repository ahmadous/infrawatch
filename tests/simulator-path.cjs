// Prouve que les mesures périodiques et incidents traversent POST /events.
// Prérequis : Kafka accessible sur localhost:9092 et backend compilé.
const assert = require('node:assert/strict');
const http = require('node:http');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const { io } = require('../frontend/node_modules/socket.io-client');
const path = require('node:path');
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
let blockIncidents = false;
let backend;
let socket;
let logs = '';
const forwarded = new Map();
const observed = new Set();
const proxy = http.createServer(async (req, res) => {
  if (req.method !== 'POST' || req.url !== '/events') { res.writeHead(404).end(); return; }
  try {
    const chunks = []; for await (const chunk of req) chunks.push(chunk);
    const body = Buffer.concat(chunks).toString();
    const measurement = JSON.parse(body);
    if (blockIncidents && measurement.value === 96) { res.writeHead(503).end(); return; }
    const response = await fetch(`http://127.0.0.1:${backendPort}/events`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body,
      signal: AbortSignal.timeout(5000),
    });
    const result = await response.text();
    if (response.ok) { const event = JSON.parse(result); forwarded.set(event.id, measurement); }
    res.writeHead(response.status, { 'Content-Type': 'application/json' }).end(result);
  } catch { if (!res.headersSent) res.writeHead(502); res.end(); }
});
let backendPort;
async function getPort() {
  const server = http.createServer(); server.listen(0, '127.0.0.1'); await once(server, 'listening');
  const port = server.address().port; await new Promise(resolve => server.close(resolve)); return port;
}
async function waitUntil(condition, description, timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) { if (condition()) return; if (backend.exitCode !== null) throw Error(`Backend arrêté : ${logs}`); await sleep(100); }
  throw Error(`Délai dépassé : ${description}. Logs : ${logs}`);
}
async function main() {
  backendPort = await getPort();
  proxy.listen(0, '127.0.0.1'); await once(proxy, 'listening');
  const proxyPort = proxy.address().port;
  backend = spawn(process.execPath, ['dist/main.js'], {
    cwd: path.join(__dirname, '../backend'),
    env: { ...process.env, PORT: String(backendPort), SIMULATOR_API_URL: `http://127.0.0.1:${proxyPort}`, KAFKA_BROKER: process.env.KAFKA_BROKER || 'localhost:9092', KAFKA_TLS: 'false', KAFKA_CREATE_TOPIC: 'true', SERVE_FRONTEND: 'false' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  backend.stdout.on('data', chunk => { logs = (logs + chunk).slice(-8000); });
  backend.stderr.on('data', chunk => { logs = (logs + chunk).slice(-8000); });
  let ready = false;
  await waitUntil(() => { if (!ready) fetch(`http://127.0.0.1:${backendPort}/health`, { signal: AbortSignal.timeout(500) }).then(r => { ready = r.ok; }).catch(() => {}); return ready; }, 'démarrage API', 30000);
  socket = io(`http://127.0.0.1:${backendPort}`, { reconnection: false });
  socket.on('update', ({ event }) => observed.add(event.id));
  await Promise.race([once(socket, 'connect'), sleep(5000).then(() => { throw Error('Connexion Socket.IO impossible'); })]);
  await waitUntil(() => [...forwarded].filter(([id]) => observed.has(id)).length >= 6, 'six mesures périodiques reçues après passage HTTP et Kafka');
  const measurements = [...forwarded].filter(([id]) => observed.has(id)).map(([, value]) => `${value.source}:${value.type}`);
  for (const source of ['server-01', 'server-02', 'server-03']) for (const type of ['CPU_USAGE', 'MEMORY_USAGE']) assert.ok(measurements.includes(`${source}:${type}`), `Mesure absente : ${source}/${type}`);
  blockIncidents = true;
  const body = JSON.stringify({ source: 'server-02', type: 'MEMORY_USAGE' });
  let response = await fetch(`http://127.0.0.1:${backendPort}/simulate/incident`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body });
  assert.equal(response.status, 503, 'Une API indisponible doit faire échouer l’incident');
  await sleep(500);
  const snapshot = await (await fetch(`http://127.0.0.1:${backendPort}/snapshot`)).json();
  assert.ok(!snapshot.events.some(e => e.source === 'server-02' && e.type === 'MEMORY_USAGE' && e.value === 96), 'Une mesure refusée ne doit pas être publiée directement dans Kafka');
  blockIncidents = false;
  response = await fetch(`http://127.0.0.1:${backendPort}/simulate/incident`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body });
  assert.equal(response.status, 201);
  const event = await response.json();
  assert.equal(event.value, 96);
  assert.equal(forwarded.get(event.id)?.source, 'server-02', 'L’incident doit passer par POST /events');
  await waitUntil(() => observed.has(event.id), 'incident diffusé après consommation Kafka');
  console.log('OK : six mesures simulées et incident via HTTP → Kafka → Socket.IO ; refus HTTP sans publication de secours.');
}
main().catch(error => { console.error(error); process.exitCode = 1; }).finally(async () => {
  socket?.disconnect();
  if (backend && backend.exitCode === null) { backend.kill('SIGTERM'); await Promise.race([once(backend, 'exit'), sleep(5000)]); if (backend.exitCode === null) backend.kill('SIGKILL'); }
  await new Promise(resolve => proxy.close(resolve));
  process.exit(process.exitCode || 0);
});
