import React, { useEffect, useRef, useState } from 'react';
import { createRoot } from 'react-dom/client';
import ReactECharts from 'echarts-for-react';
import { io, Socket } from 'socket.io-client';
import './style.css';

type Event = { id: string; source: string; type: 'CPU_USAGE' | 'MEMORY_USAGE'; value: number; timestamp: string };
type Alert = { id: string; source: string; type: 'CPU_USAGE' | 'MEMORY_USAGE'; value: number; status: 'active' | 'acknowledged' | 'resolved'; createdAt: string };
type Snapshot = { events: Event[]; alerts: Alert[] };
const api = import.meta.env.VITE_API_URL ?? (import.meta.env.DEV ? 'http://localhost:3000' : window.location.origin);
const time = (date: string) => new Date(date).toLocaleTimeString('fr-FR');
function App() {
  const [events, setEvents] = useState<Event[]>([]);
  const [alerts, setAlerts] = useState<Alert[]>([]);
  const [connected, setConnected] = useState(false);
  const [simulating, setSimulating] = useState(false);
  const [error, setError] = useState('');
  const [source, setSource] = useState('server-01');
  const [incidentType, setIncidentType] = useState<'CPU_USAGE' | 'MEMORY_USAGE'>('CPU_USAGE');
  const socketRef = useRef<Socket | null>(null);
  const timerRef = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  useEffect(() => {
    const socket = io(api, { reconnection: true, reconnectionDelay: 1000 });
    socketRef.current = socket;
    let version = 0;
    socket.on('connect', () => {
      setConnected(true); setError('');
      const currentVersion = version;
      void fetch(`${api}/snapshot`).then(r => { if (!r.ok) throw new Error(); return r.json() as Promise<Snapshot>; }).then(data => {
        setEvents(previous => [...new Map([...data.events, ...previous].map(e => [e.id, e])).values()].sort((a,b) => a.timestamp.localeCompare(b.timestamp)).slice(-100));
        if (version === currentVersion) setAlerts(data.alerts);
      }).catch(() => setError('Impossible de récupérer l’historique récent.'));
    });
    socket.on('disconnect', () => setConnected(false));
    socket.on('update', (data: { event: Event; alerts: Alert[] }) => { version++; setEvents(previous => [...previous.filter(e => e.id !== data.event.id), data.event].slice(-100)); setAlerts(data.alerts); });
    socket.on('alerts', (data: Alert[]) => { version++; setAlerts(data); });
    return () => { if (timerRef.current) clearTimeout(timerRef.current); socket.disconnect(); };
  }, []);
  async function action(path: string, method: string, body?: object) {
    try { const res = await fetch(`${api}${path}`, { method, ...(body ? { headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) } : {}) }); if (!res.ok) throw new Error(); setError(''); }
    catch { setError('Action impossible. Vérifiez que l’API et Kafka sont disponibles.'); }
  }
  function cutConnection() {
    const socket = socketRef.current;
    if (!socket || !connected || simulating) return;
    setSimulating(true); socket.disconnect();
    timerRef.current = setTimeout(() => { socket.connect(); setSimulating(false); }, 8000);
  }
  const active = alerts.filter(a => a.status !== 'resolved');
  const cpuEvents = events.filter(e => e.source === source && e.type === 'CPU_USAGE');
  const memoryEvents = events.filter(e => e.source === source && e.type === 'MEMORY_USAGE');
  const latest = cpuEvents.at(-1);
  const chart = (items: Event[], name: string) => ({ color: ['#2563eb'], tooltip: { trigger: 'axis' }, grid: { top: 24, right: 24, bottom: 40, left: 48 }, xAxis: { type: 'category', data: items.slice(-30).map(e => time(e.timestamp)), axisLabel: { color: '#647994' }, axisLine: { lineStyle: { color: '#c9d8e9' } } }, yAxis: { type: 'value', min: 0, max: 100, axisLabel: { color: '#647994', formatter: '{value} %' }, splitLine: { lineStyle: { color: '#e6edf6' } } }, series: [{ name, type: 'line', smooth: true, data: items.slice(-30).map(e => e.value), areaStyle: { opacity: .12 }, ...({ markLine: { silent: true, symbol: 'none', data: [{ yAxis: 90, label: { formatter: 'Seuil 90 %' }, lineStyle: { color: '#d34450', type: 'dashed' } }] } }) }] });
  return <div className="app"><header><div><div className="brand"><span className="logo">◈</span> InfraWatch</div><p>Supervision des serveurs</p></div><div className={'connection '+(connected?'online':'offline')}><span/> {connected?'Connecté':simulating?'Coupure simulée':'Reconnexion en cours'}</div></header>
    <main><div className="intro"><div><div className="eyebrow">Vue d’ensemble / {source}</div><h1>Vue d’ensemble</h1><p>Suivi des serveurs et de leurs alertes</p></div><div className="buttons"><label className="control">Serveur<select value={source} onChange={e => setSource(e.target.value)}><option>server-01</option><option>server-02</option><option>server-03</option></select></label><label className="control">Incident<select value={incidentType} onChange={e => setIncidentType(e.target.value as 'CPU_USAGE' | 'MEMORY_USAGE')}><option value="CPU_USAGE">CPU</option><option value="MEMORY_USAGE">Mémoire</option></select></label><button className="secondary" onClick={cutConnection} disabled={!connected || simulating}>Simuler une coupure</button><button className="primary" onClick={() => void action('/simulate/incident','POST', { source, type: incidentType })} disabled={!connected}>Simuler un incident</button></div></div>
    {error && <div role="alert" className="error">{error}</div>}
    {!connected && <div role="status" className="notice">Connexion interrompue. {simulating ? 'Rétablissement automatique dans quelques secondes.' : 'Tentative de reconnexion automatique…'} Les données récentes seront rechargées à la reprise.</div>}
    <section className="metrics"><article><span>CPU actuel</span><strong>{latest ? `${latest.value} %` : '—'}</strong><small>Dernière mesure reçue</small></article><article><span>Événements récents</span><strong>{events.length}</strong><small>100 derniers au maximum</small></article><article><span>Alertes ouvertes</span><strong className={active.length?'red':''}>{active.length}</strong><small>CPU ou mémoire ≥ 90 %</small></article><article><span>Dernière mise à jour</span><strong className="clock">{latest ? time(latest.timestamp) : '—'}</strong><small>Heure locale</small></article></section>
    <section className="layout"><article className="panel graph"><div className="panelhead"><div><h2>Utilisation CPU</h2><p>30 dernières mesures · {source}</p></div><span className="legend">● CPU</span></div>{cpuEvents.length ? <ReactECharts option={chart(cpuEvents, 'CPU')} style={{height: 290}} notMerge /> : <div className="empty">En attente des premières mesures…</div>}</article><article className="panel"><div className="panelhead"><div><h2>Alertes</h2><p>CPU ou mémoire à partir de 90 %</p></div><span className="count">{active.length} ouvertes</span></div><div className="alertlist">{alerts.length===0 ? <div className="empty">Aucune alerte pour le moment.</div> : alerts.slice(0,8).map(a => <div className="alert" key={a.id}><div><b>{a.status==='resolved'?'✓':'!'} &nbsp; {a.type === 'CPU_USAGE' ? 'CPU élevé' : 'Mémoire élevée'}</b><p>{a.source} · {a.value} % · {time(a.createdAt)}</p><span className={'badge '+a.status}>{a.status==='active'?'Critique':a.status==='acknowledged'?'Acquittée':'Résolue'}</span></div>{a.status==='active' && <button className="ack" onClick={() => void action(`/alerts/${a.id}/acknowledge`,'PATCH')}>Acquitter</button>}</div>)}</div></article></section>
    <section className="panel eventpanel"><div className="panelhead"><div><h2>Utilisation mémoire</h2><p>30 dernières mesures · {source}</p></div><span className="legend">● Mémoire</span></div>{memoryEvents.length ? <ReactECharts option={chart(memoryEvents, 'Mémoire')} style={{height: 250}} notMerge /> : <div className="empty">En attente des premières mesures…</div>}</section>
    <section className="panel eventpanel"><div className="panelhead"><div><h2>Flux des événements</h2><p>Mesures reçues via Kafka</p></div><span className="legend">● En direct</span></div><div className="tablewrap"><table><thead><tr><th>Heure</th><th>Source</th><th>Type</th><th>Valeur</th><th>État</th></tr></thead><tbody>{[...events].reverse().slice(0,10).map(e=><tr key={e.id}><td>{time(e.timestamp)}</td><td>{e.source}</td><td>{e.type}</td><td>{e.value} %</td><td><span className={'badge '+(e.value>=90?'active':'resolved')}>{e.value>=90?'Critique':'Normal'}</span></td></tr>)}</tbody></table>{!events.length && <div className="empty">Aucun événement reçu.</div>}</div></section>
    <footer>InfraWatch · Données simulées</footer></main></div>;
}

createRoot(document.getElementById('root')!).render(<React.StrictMode><App /></React.StrictMode>);
