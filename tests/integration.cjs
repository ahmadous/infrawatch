// Test de bout en bout sur une instance locale déjà démarrée.
const assert = require('node:assert/strict');
const { io } = require('../frontend/node_modules/socket.io-client');
const base = process.env.API_URL || 'http://localhost:3000';
const source = `integration-${Date.now()}`;
const socket = io(base, { reconnectionDelay: 100, timeout: 5000 });
const timeout = ms => new Promise((_, reject) => setTimeout(() => reject(new Error('Délai dépassé')), ms));
function once(name, predicate = () => true) {
  return Promise.race([new Promise(resolve => {
    const handler = data => { if (predicate(data)) { socket.off(name, handler); resolve(data); } };
    socket.on(name, handler);
  }), timeout(10000)]);
}
async function post(value, type = 'CPU_USAGE') {
  const res = await fetch(`${base}/events`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ source, value, type }) });
  assert.equal(res.status, 201);
  return res.json();
}
async function main() {
  await once('connect');
  const invalid = await fetch(`${base}/events`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ source, value: 101 }) });
  assert.equal(invalid.status, 400);
  let received = once('update', d => d.event.source === source && d.event.value === 96);
  await post(96);
  let update = await received;
  let alert = update.alerts.find(a => a.source === source && a.status === 'active');
  assert.ok(alert, 'Alerte critique absente');
  const ack = await fetch(`${base}/alerts/${alert.id}/acknowledge`, { method: 'PATCH' });
  assert.equal((await ack.json()).status, 'acknowledged');
  received = once('update', d => d.event.source === source && d.event.type === 'MEMORY_USAGE');
  await post(95, 'MEMORY_USAGE');
  update = await received;
  assert.equal(update.alerts.find(a => a.id === alert.id).status, 'acknowledged', 'Une mesure mémoire ne doit pas résoudre une alerte CPU');
  const memoryAlert = update.alerts.find(a => a.source === source && a.type === 'MEMORY_USAGE' && a.status === 'active');
  assert.ok(memoryAlert, 'Alerte mémoire indépendante absente');
  received = once('update', d => d.event.source === source && d.event.type === 'MEMORY_USAGE' && d.event.value === 55);
  await post(55, 'MEMORY_USAGE');
  update = await received;
  assert.equal(update.alerts.find(a => a.id === memoryAlert.id).status, 'resolved');
  assert.equal(update.alerts.find(a => a.id === alert.id).status, 'acknowledged');
  received = once('update', d => d.event.source === source && d.event.value === 40);
  await post(40);
  update = await received;
  assert.equal(update.alerts.find(a => a.id === alert.id).status, 'resolved');
  const reconnected = once('connect');
  socket.io.engine.close(); // Rupture de transport : Socket.IO doit se reconnecter sans appel manuel à connect().
  await reconnected;
  const snapshot = await (await fetch(`${base}/snapshot`)).json();
  assert.ok(snapshot.events.some(e => e.source === source && e.value === 40));
  console.log('OK : validation, Kafka, temps réel, alerte, acquittement, résolution et reconnexion automatique.');
}
main().catch(error => { console.error(error); process.exitCode = 1; }).finally(() => { socket.disconnect(); process.exit(process.exitCode || 0); });
