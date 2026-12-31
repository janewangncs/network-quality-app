import React, { useState, useEffect, useMemo, useRef } from 'react';
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  Clock,
  Globe,
  MapPin,
  Search,
  Server,
  ShieldAlert,
  Wifi,
  Zap,
  X,
  ChevronUp,
  ChevronDown,
  ArrowUpRight,
  Radio,
  School,
  Layers,
  Terminal,
  RefreshCw,
  Check,
  Send,
  Filter,
  BarChart3,
} from 'lucide-react';

// --- Design Tokens ---
const HOURS = ['07:00','08:00','09:00','10:00','11:00','12:00','13:00','14:00','15:00','16:00','17:00','18:00'];
const TIME_RANGES = ['15m', '1h', '24h', '7d'];
const RANGE_MINUTES = { '15m': 15, '1h': 60, '24h': 1440, '7d': 10080 };
const SEVERITIES = ['All', 'Critical', 'Degraded', 'Healthy'];

const SEV_COLORS = { Critical: '#F43F5E', Degraded: '#F59E0B', Healthy: '#10B981' };
const SEV_BADGE = {
  Critical: 'bg-rose-500/10 text-rose-300 border-rose-500/30',
  Degraded: 'bg-amber-500/10 text-amber-300 border-amber-500/30',
  Healthy: 'bg-emerald-500/10 text-emerald-300 border-emerald-500/30',
};
const SEV_RANK = { Critical: 0, Degraded: 1, Healthy: 2 };
const STATUS_STYLE = {
  Active: 'text-rose-300',
  Escalated to Zone IT: 'text-amber-300',
  Acknowledged: 'text-cyan-300',
  Investigating: 'text-cyan-300',
  Operational: 'text-emerald-300',
};

const ISLAND_PATH =
  'M 78 242 C 95 210, 128 182, 168 164 C 202 148, 224 118, 260 94 C 296 70, 342 56, 392 62 C 438 67, 472 86, 514 102 C 556 118, 608 128, 658 148 C 702 166, 742 184, 756 212 C 768 236, 738 258, 702 272 C 656 290, 608 308, 556 322 C 508 335, 468 352, 424 358 C 378 364, 338 344, 298 326 C 254 306, 206 298, 164 294 C 122 290, 64 270, 78 242 Z';

const ZONE_REGIONS = {
  North: 'M 220 40 L 590 40 L 590 175 L 495 190 L 365 182 L 220 150 Z',
  West: 'M 60 150 L 365 150 L 365 375 L 60 375 Z',
  South: 'M 365 182 L 495 190 L 515 375 L 365 375 Z',
  East: 'M 495 140 L 780 140 L 780 350 L 515 350 Z',
  Central: 'M 365 152 L 495 142 L 495 189 L 365 181 Z',
};
const ZONE_LABELS = {
  North: { x: 400, y: 108 },
  West: { x: 205, y: 268 },
  South: { x: 435, y: 288 },
  East: { x: 635, y: 245 },
  Central: { x: 428, y: 168 },
};

// Project Singapore lat/lon onto the stylized map's 820x420 viewBox.
function projectToMap(lat, lon) {
  const x = 40 + ((lon - 103.6) / 0.44) * 720;
  const y = 25 + ((1.47 - lat) / 0.31) * 345;
  return { x: Math.max(50, Math.min(790, x)), y: Math.max(30, Math.min(400, y)) };
}

function getSeverityBadge(sev) {
  return SEV_BADGE[sev] || SEV_BADGE.Healthy;
}

function Sparkline({ data, color, height = 42 }) {
  if (!data || data.length < 2) {
    return <div style={{ height }} className="flex items-center text-[10px] text-slate-500">insufficient data</div>;
  }
  const w = 240;
  const min = Math.min(...data);
  const max = Math.max(...data);
  const span = max - min || 1;
  const pts = data.map((v, i) => {
    const x = (i / (data.length - 1)) * w;
    const y = height - 4 - ((v - min) / span) * (height - 8);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });
  const gid = `spark-${color.replace('#', '')}`;
  return (
    <svg viewBox={`0 0 ${w} ${height}`} className="w-full" style={{ height }} preserveAspectRatio="none">
      <defs>
        <linearGradient id={gid} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stopColor={color} stopOpacity="0.35" />
          <stop offset="100%" stopColor={color} stopOpacity="0" />
        </linearGradient>
      </defs>
      <polygon points={`0,${height} ${pts.join(' ')} ${w},${height}`} fill={`url(#${gid})`} />
      <polyline points={pts.join(' ')} fill="none" stroke={color} strokeWidth="1.6" strokeLinejoin="round" strokeLinecap="round" />
      <circle cx={w} cy={pts[pts.length - 1].split(',')[1]} r="2.4" fill={color} />
    </svg>
  );
}

export default function App() {
  const [data, setData] = useState(null);
  const [error, setError] = useState(null);
  const [live, setLive] = useState(true);
  const [timeRange, setTimeRange] = useState('1h');
  const [selectedZone, setSelectedZone] = useState('All Zones');
  const [selectedArea, setSelectedArea] = useState('All Areas');
  const [selectedSeverity, setSelectedSeverity] = useState('All');
  const [selectedHourFilter, setSelectedHourFilter] = useState(null);
  const [searchQuery, setSearchQuery] = useState('');
  const [mapMode, setMapMode] = useState('pins');
  const [hoveredPin, setHoveredPin] = useState(null);
  const [drawerSchool, setDrawerSchool] = useState(null);
  const [sortConfig, setSortConfig] = useState({ key: 'severity', dir: 'asc' });
  const [lastUpdated, setLastUpdated] = useState(null);
  const [actionBusy, setActionBusy] = useState(false);
  const fetchRef = useRef(null);

  const refresh = async () => {
    try {
      const res = await fetch(`/api/dashboard?range=${RANGE_MINUTES[timeRange]}`);
      const json = await res.json();
      if (json.error) { setError(json.error); } else { setError(null); setData(json); setLastUpdated(new Date()); }
    } catch (e) {
      setError(String(e));
    }
  };

  useEffect(() => { refresh(); /* eslint-disable-next-line */ }, [timeRange]);

  useEffect(() => {
    if (!live) return undefined;
    const id = setInterval(refresh, 15000);
    return () => clearInterval(id);
  }, [live, timeRange]);

  const zones = data?.zones || [];
  const zoneToAreas = data?.zoneToAreas || {};
  const schools = data?.schools || [];
  const kpis = data?.kpis || {};
  const zoneStats = data?.zoneStats || [];
  const hoursData = data?.hoursData || {};
  const schoolHourBad = data?.schoolHourBad || {};

  const handleUpdateStatus = async (id, action) => {
    setActionBusy(true);
    try {
      await fetch('/api/actions', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ school_code: id, action }),
      });
      await refresh();
      setDrawerSchool(null);
    } finally {
      setActionBusy(false);
    }
  };

  const handleSort = (key) => {
    setSortConfig((prev) =>
      prev.key === key ? { key, dir: prev.dir === 'asc' ? 'desc' : 'asc' } : { key, dir: 'asc' }
    );
  };

  const filteredSchools = useMemo(() => {
    let list = schools.filter((s) => {
      if (selectedZone !== 'All Zones' && s.zone !== selectedZone) return false;
      if (selectedArea !== 'All Areas' && s.area !== selectedArea) return false;
      if (selectedSeverity !== 'All' && s.severity !== selectedSeverity) return false;
      if (selectedHourFilter && schoolHourBad[`${s.code}|${parseInt(selectedHourFilter, 10)}`] === undefined) return false;
      if (selectedHourFilter && schoolHourBad[`${s.code}|${parseInt(selectedHourFilter, 10)}`] === 0) return false;
      if (searchQuery) {
        const q = searchQuery.toLowerCase();
        if (!s.name.toLowerCase().includes(q) && !s.code.toLowerCase().includes(q)) return false;
      }
      return true;
    });
    const { key, dir } = sortConfig;
    list = [...list].sort((a, b) => {
      let av; let bv;
      if (key === 'severity') { av = SEV_RANK[a.severity]; bv = SEV_RANK[b.severity]; }
      else if (key === 'name') { av = a.name; bv = b.name; }
      else if (key === 'duration') { av = a.surfacedAt === '—' ? 1e15 : a.surfacedAt; bv = b.surfacedAt === '—' ? 1e15 : b.surfacedAt; }
      else { av = a[key]; bv = b[key]; }
      if (av < bv) return dir === 'asc' ? -1 : 1;
      if (av > bv) return dir === 'asc' ? 1 : -1;
      return 0;
    });
    return list;
  }, [schools, selectedZone, selectedArea, selectedSeverity, selectedHourFilter, searchQuery, sortConfig, schoolHourBad]);

  const activeFilters =
    (selectedZone !== 'All Zones' ? 1 : 0) + (selectedArea !== 'All Areas' ? 1 : 0) +
    (selectedSeverity !== 'All' ? 1 : 0) + (selectedHourFilter ? 1 : 0) + (searchQuery ? 1 : 0);

  const resetFilters = () => {
    setSelectedZone('All Zones'); setSelectedArea('All Areas'); setSelectedSeverity('All');
    setSelectedHourFilter(null); setSearchQuery('');
  };

  const zoneWorst = (zone) => {
    const zs = schools.filter((s) => s.zone === zone);
    if (!zs.length) return 'Healthy';
    if (zs.some((s) => s.severity === 'Critical')) return 'Critical';
    if (zs.some((s) => s.severity === 'Degraded')) return 'Degraded';
    return 'Healthy';
  };

  const heatLevelFor = (zone, hour) => {
    const cell = hoursData[zone]?.[hour];
    return cell ? cell.level : 0;
  };

  if (error && !data) {
    return (
      <div className="min-h-screen bg-[#0B0F19] text-slate-200 flex items-center justify-center p-8">
        <div className="max-w-md p-6 rounded-2xl bg-[#131B2E] border border-rose-500/30">
          <h2 className="text-lg font-semibold text-rose-300 mb-2">Backend error</h2>
          <p className="text-xs text-slate-400 font-mono-tech">{error}</p>
        </div>
      </div>
    );
  }
  if (!data) {
    return (
      <div className="min-h-screen bg-[#0B0F19] text-slate-400 flex items-center justify-center gap-3 text-sm">
        <RefreshCw className="w-4 h-4 animate-spin" /> Connecting to MOE NetVision telemetry…
      </div>
    );
  }

  const areaOptions = selectedZone !== 'All Zones' ? zoneToAreas[selectedZone] || [] : Object.values(zoneToAreas).flat();
  const uniqueAreas = [...new Set(areaOptions)].sort();
  const activeDrawerData = drawerSchool ? schools.find((s) => s.id === drawerSchool) : null;

  const SortIcon = ({ col }) =>
    sortConfig.key === col ? (
      sortConfig.dir === 'asc' ? <ChevronUp className="w-3 h-3 text-cyan-400" /> : <ChevronDown className="w-3 h-3 text-cyan-400" />
    ) : null;

  return (
    <div className="min-h-screen bg-[#0B0F19] text-slate-200 antialiased">
      {/* ===== Header ===== */}
      <header className="sticky top-0 z-40 bg-[#0B0F19]/95 backdrop-blur-xl border-b border-[#1E293B]">
        <div className="max-w-[1600px] mx-auto px-4 sm:px-6 py-3">
          <div className="flex flex-wrap items-center gap-3">
            <div className="flex items-center gap-2.5 mr-auto">
              <div className="w-9 h-9 rounded-xl bg-gradient-to-br from-cyan-500 to-blue-600 flex items-center justify-center shadow-lg shadow-cyan-500/20">
                <Radio className="w-4.5 h-4.5 text-white" />
              </div>
              <div>
                <h1 className="text-base font-bold text-white leading-tight tracking-tight">MOE Singapore NetVision</h1>
                <p className="text-[10px] text-slate-500 font-mono-tech">ISLANDWIDE SCHOOL NETWORK OPERATIONS · SGT</p>
              </div>
            </div>
            <div className="relative">
              <Search className="w-3.5 h-3.5 absolute left-3 top-1/2 -translate-y-1/2 text-slate-500" />
              <input
                value={searchQuery}
                onChange={(e) => setSearchQuery(e.target.value)}
                placeholder="Search school / code…"
                className="w-52 sm:w-64 bg-[#131B2E] border border-[#1E293B] rounded-lg pl-9 pr-3 py-2 text-xs text-slate-200 placeholder-slate-500 focus:outline-none focus:border-cyan-500/50"
              />
            </div>
            <button
              onClick={() => setLive((v) => !v)}
              className={`flex items-center gap-2 px-3.5 py-2 rounded-lg text-xs font-medium border transition ${
                live
                  ? 'bg-emerald-500/10 text-emerald-300 border-emerald-500/30'
                  : 'bg-[#131B2E] text-slate-400 border-[#1E293B]'
              }`}
            >
              <span className={`relative flex h-2 w-2 ${live ? '' : 'bg-slate-500'}`}>
                {live && <span className="animate-ping absolute inline-flex h-full w-full rounded-full bg-emerald-400 opacity-75" />}
                {live && <span className="relative inline-flex rounded-full h-2 w-2 bg-emerald-400" />}
              </span>
              {live ? 'Live · 15s' : 'Paused'}
            </button>
          </div>

          <div className="mt-3 flex flex-wrap items-center gap-2">
            {['All Zones', ...zones].map((z) => (
              <button
                key={z}
                onClick={() => { setSelectedZone(z); setSelectedArea('All Areas'); }}
                className={`px-3 py-1.5 rounded-lg text-xs font-medium border transition ${
                  selectedZone === z
                    ? 'bg-cyan-500/15 text-cyan-300 border-cyan-500/40'
                    : 'bg-[#131B2E] text-slate-400 border-[#1E293B] hover:text-slate-200'
                }`}
              >
                {z}
              </button>
            ))}
            <select
              value={selectedArea}
              onChange={(e) => setSelectedArea(e.target.value)}
              className="bg-[#131B2E] border border-[#1E293B] rounded-lg px-2.5 py-1.5 text-xs text-slate-300 focus:outline-none focus:border-cyan-500/50"
            >
              <option>All Areas</option>
              {uniqueAreas.map((a) => <option key={a}>{a}</option>)}
            </select>
            <select
              value={selectedSeverity}
              onChange={(e) => setSelectedSeverity(e.target.value)}
              className="bg-[#131B2E] border border-[#1E293B] rounded-lg px-2.5 py-1.5 text-xs text-slate-300 focus:outline-none focus:border-cyan-500/50"
            >
              {SEVERITIES.map((s) => <option key={s}>{s === 'All' ? 'All Severities' : s}</option>)}
            </select>
            {selectedHourFilter && (
              <button
                onClick={() => setSelectedHourFilter(null)}
                className="flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-xs font-medium bg-amber-500/10 text-amber-300 border border-amber-500/30"
              >
                <Clock className="w-3 h-3" /> {selectedHourFilter} hrs <X className="w-3 h-3" />
              </button>
            )}
            <div className="ml-auto flex items-center gap-1 bg-[#131B2E] border border-[#1E293B] rounded-lg p-0.5">
              {TIME_RANGES.map((t) => (
                <button
                  key={t}
                  onClick={() => setTimeRange(t)}
                  className={`px-2.5 py-1 rounded-md text-[11px] font-medium transition ${
                    timeRange === t ? 'bg-cyan-500/20 text-cyan-300' : 'text-slate-400 hover:text-slate-200'
                  }`}
                >
                  {t}
                </button>
              ))}
            </div>
            <span className="text-[10px] font-mono-tech text-slate-500 flex items-center gap-1.5">
              <RefreshCw className="w-3 h-3" /> Updated {lastUpdated ? lastUpdated.toLocaleTimeString('en-GB', { timeZone: 'Asia/Singapore' }) : '—'}
            </span>
          </div>
        </div>
      </header>

      <main className="max-w-[1600px] mx-auto px-4 sm:px-6 py-6 space-y-6">
        {error && (
          <div className="text-xs text-rose-300 bg-rose-500/10 border border-rose-500/30 rounded-xl px-4 py-2 font-mono-tech">{error}</div>
        )}

        {/* ===== KPI Row ===== */}
        <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-4 gap-4">
          <div className="p-4 rounded-2xl bg-[#131B2E]/90 backdrop-blur-md border border-[#1E293B]">
            <div className="flex items-center justify-between">
              <span className="text-[10px] font-mono-tech text-slate-500 uppercase tracking-wider">Impacted Schools</span>
              <School className="w-4 h-4 text-cyan-400/60" />
            </div>
            <div className="mt-2.5 flex items-end gap-2.5">
              <span className="text-3xl font-bold text-white">{kpis.impacted}</span>
              <span className="text-[11px] text-slate-500 pb-1.5">/ {kpis.total} islandwide</span>
            </div>
            <div className="mt-2.5 flex gap-1.5">
              <span className="px-1.5 py-0.5 rounded bg-rose-500/10 text-rose-300 text-[10px] font-mono-tech border border-rose-500/20">{kpis.crit} Critical</span>
              <span className="px-1.5 py-0.5 rounded bg-amber-500/10 text-amber-300 text-[10px] font-mono-tech border border-amber-500/20">{kpis.deg} Degraded</span>
            </div>
          </div>

          <div className="p-4 rounded-2xl bg-[#131B2E]/90 backdrop-blur-md border border-[#1E293B]">
            <div className="flex items-center justify-between">
              <span className="text-[10px] font-mono-tech text-slate-500 uppercase tracking-wider">Worst Affected Zone</span>
              <Globe className="w-4 h-4 text-cyan-400/60" />
            </div>
            <div className="mt-2.5 flex items-end gap-2.5">
              <span className="text-2xl font-bold text-white">{kpis.worstZone ? kpis.worstZone.zone : '—'}</span>
              <span className="text-[11px] text-slate-500 pb-1">Zone</span>
            </div>
            <div className="mt-2.5 text-[10px] font-mono-tech text-slate-400 flex items-center gap-1.5">
              <Activity className="w-3 h-3 text-cyan-400" /> avg {kpis.worstZone ? kpis.worstZone.avgLat : 0} ms latency · {kpis.worstZone ? kpis.worstZone.affected : 0} impacted
            </div>
          </div>

          <div className="p-4 rounded-2xl bg-[#131B2E]/90 backdrop-blur-md border border-[#1E293B]">
            <div className="flex items-center justify-between">
              <span className="text-[10px] font-mono-tech text-slate-500 uppercase tracking-wider">Peak Issue Window</span>
              <Clock className="w-4 h-4 text-cyan-400/60" />
            </div>
            <div className="mt-2.5 flex items-end gap-2.5">
              <span className="text-2xl font-bold text-white font-mono-tech">{kpis.peakWindow}</span>
            </div>
            <div className="mt-2.5 text-[10px] font-mono-tech text-slate-400">Peak degraded telemetry window · school hours</div>
          </div>

          <div className="p-4 rounded-2xl bg-[#131B2E]/90 backdrop-blur-md border border-[#1E293B]">
            <div className="flex items-center justify-between">
              <span className="text-[10px] font-mono-tech text-slate-500 uppercase tracking-wider">Active Packet Loss Alerts</span>
              <ShieldAlert className="w-4 h-4 text-cyan-400/60" />
            </div>
            <div className="mt-2.5 flex items-end gap-2.5">
              <span className="text-3xl font-bold text-white">{kpis.packetLossAlerts}</span>
              <span className="text-[11px] text-slate-500 pb-1.5">&gt; 0.4% loss</span>
            </div>
            <div className="mt-1.5 -mb-2"><Sparkline data={kpis.alertsSpark} color="#06B6D4" height={30} /></div>
          </div>
        </div>

        {/* ===== Singapore Map ===== */}
        <section className="bg-[#131B2E]/90 backdrop-blur-md border border-[#1E293B] rounded-2xl p-5">
          <div className="flex flex-wrap items-center justify-between gap-3 mb-4">
            <div>
              <h2 className="text-sm font-semibold text-white">Singapore Geographical Problem Area Map</h2>
              <p className="text-xs text-slate-400">
                {mapMode === 'pins' ? 'Hover a pin for live metrics · click to inspect the school' : 'Zone-level problem intensity overlay'} · 1.3521° N, 103.8198° E
              </p>
            </div>
            <div className="flex items-center bg-[#0B0F19] border border-[#1E293B] rounded-lg p-0.5">
              <button
                onClick={() => setMapMode('pins')}
                className={`px-3 py-1.5 rounded-md text-xs font-medium transition flex items-center gap-1.5 ${
                  mapMode === 'pins' ? 'bg-cyan-500/20 text-cyan-300 border border-cyan-500/30' : 'text-slate-400 hover:text-slate-200 border border-transparent'
                }`}
              >
                <MapPin className="w-3.5 h-3.5" /> School Pins
              </button>
              <button
                onClick={() => setMapMode('heatmap')}
                className={`px-3 py-1.5 rounded-md text-xs font-medium transition flex items-center gap-1.5 ${
                  mapMode === 'heatmap' ? 'bg-cyan-500/20 text-cyan-300 border border-cyan-500/30' : 'text-slate-400 hover:text-slate-200 border border-transparent'
                }`}
              >
                <Layers className="w-3.5 h-3.5" /> Zone Problem Heatmap
              </button>
            </div>
          </div>

          <div className="relative w-full h-[340px] sm:h-[400px] lg:h-[430px] bg-[#080C15] border border-[#1E293B] rounded-xl overflow-hidden">
            <svg viewBox="0 0 820 420" className="w-full h-full select-none">
              <defs>
                <pattern id="sgGrid" width="32" height="32" patternUnits="userSpaceOnUse">
                  <path d="M 32 0 L 0 0 0 32" fill="none" stroke="#1E293B" strokeOpacity="0.35" strokeWidth="0.7" />
                </pattern>
                <radialGradient id="sgOceanGlow" cx="50%" cy="50%" r="60%">
                  <stop offset="0%" stopColor="#06B6D4" stopOpacity="0.08" />
                  <stop offset="100%" stopColor="#080C15" stopOpacity="0" />
                </radialGradient>
                <clipPath id="sgIslandClip">
                  <path d={ISLAND_PATH} />
                </clipPath>
                <filter id="glowSoft" x="-50%" y="-50%" width="200%" height="200%">
                  <feGaussianBlur stdDeviation="3.5" result="blur" />
                  <feMerge><feMergeNode in="blur" /><feMergeNode in="SourceGraphic" /></feMerge>
                </filter>
              </defs>

              <rect width="820" height="420" fill="url(#sgGrid)" />
              <rect width="820" height="420" fill="url(#sgOceanGlow)" />
              <text x="16" y="24" className="fill-slate-600 text-[10px] font-mono-tech">1.3521° N, 103.8198° E · MOE ISLANDWIDE MESH</text>

              <path d="M 118 322 C 148 312, 198 316, 224 334 C 242 346, 218 368, 178 364 C 140 360, 102 338, 118 322 Z" fill="#0D1526" stroke="#1E293B" strokeWidth="1.2" />
              <text x="172" y="346" textAnchor="middle" className="fill-slate-600 text-[8.5px] font-mono-tech">JURONG ISL.</text>
              <path d="M 382 372 C 402 365, 428 368, 444 378 C 434 388, 404 390, 382 372 Z" fill="#0D1526" stroke="#1E293B" strokeWidth="1.2" />
              <text x="415" y="400" textAnchor="middle" className="fill-slate-600 text-[8px] font-mono-tech">SENTOSA</text>
              <path d="M 672 118 C 690 108, 718 112, 728 124 C 712 134, 686 134, 672 118 Z" fill="#0D1526" stroke="#1E293B" strokeWidth="1" />
              <path d="M 744 128 C 764 118, 788 126, 792 146 C 776 156, 750 150, 744 128 Z" fill="#0D1526" stroke="#1E293B" strokeWidth="1" />

              <path d={ISLAND_PATH} fill="#0F172A" stroke="#1E293B" strokeWidth="1.5" filter="url(#glowSoft)" />
              <path d={ISLAND_PATH} fill="none" stroke="#06B6D4" strokeOpacity="0.35" strokeWidth="2.5" filter="url(#glowSoft)" />

              {/* Zone problem regions (heatmap mode) / clickable zones */}
              {zones.map((z) => {
                const worst = zoneWorst(z);
                const active = selectedZone === z;
                const fill = mapMode === 'heatmap' ? SEV_COLORS[worst] : '#06B6D4';
                const op = mapMode === 'heatmap' ? (worst === 'Critical' ? 0.42 : worst === 'Degraded' ? 0.25 : 0.06) : active ? 0.12 : 0.03;
                return (
                  <g key={z} onClick={() => setSelectedZone(selectedZone === z ? 'All Zones' : z)} className="cursor-pointer">
                    <path d={ZONE_REGIONS[z]} fill={fill} fillOpacity={op} stroke={active ? '#06B6D4' : '#334155'} strokeWidth={active ? 2 : 1.2} strokeDasharray={active ? '0' : '4 3'} />
                    <text x={ZONE_LABELS[z].x} y={ZONE_LABELS[z].y} textAnchor="middle" className={`text-[10px] font-mono-tech pointer-events-none ${active ? 'fill-cyan-300' : 'fill-slate-400'}`}>
                      {z.toUpperCase()}
                    </text>
                  </g>
                );
              })}

              {/* School pins */}
              {mapMode === 'pins' &&
                schools.map((s) => {
                  if (!s.lat || !s.lon) return null;
                  const { x, y } = projectToMap(s.lat, s.lon);
                  const color = SEV_COLORS[s.severity];
                  const isHover = hoveredPin === s.id;
                  return (
                    <g
                      key={s.id}
                      transform={`translate(${x}, ${y})`}
                      className="cursor-pointer"
                      onMouseEnter={() => setHoveredPin(s.id)}
                      onMouseLeave={() => setHoveredPin(null)}
                      onClick={() => setDrawerSchool(s.id)}
                    >
                      {s.severity === 'Critical' && (
                        <circle className="radar-ring" r="7" fill="none" stroke="#F43F5E" strokeWidth="1.5" />
                      )}
                      <circle r={isHover ? 7 : 5.5} fill={color} fillOpacity="0.9" stroke="#0B0F19" strokeWidth="1.5" filter="url(#glowSoft)" />
                      {isHover && (
                        <g transform="translate(12, -14)">
                          <rect x="0" y="0" rx="8" width="172" height="76" fill="#0D1322" fillOpacity="0.97" stroke="#1E293B" />
                          <text x="10" y="17" className="fill-white text-[9px] font-semibold">{s.name.length > 26 ? `${s.name.slice(0, 26)}…` : s.name}</text>
                          <text x="10" y="33" className="fill-slate-400 text-[8px] font-mono-tech">{s.code} · {s.zone} · {s.severity}</text>
                          <text x="10" y="49" className="fill-cyan-300 text-[9px] font-mono-tech">{s.latency} ms · {s.loss}% loss</text>
                          <text x="10" y="65" className="fill-slate-500 text-[8px] font-mono-tech">{s.surfacedAt !== '—' ? `surfaced ${s.surfacedAt}` : 'nominal'}</text>
                        </g>
                      )}
                    </g>
                  );
                })}
            </svg>

            {/* Floating legend */}
            <div className="absolute bottom-3 left-3 flex flex-col gap-1.5 bg-[#0B0F19]/85 backdrop-blur-md border border-[#1E293B] rounded-xl px-3 py-2.5 text-[10px] font-mono-tech text-slate-400">
              <span className="flex items-center gap-1.5"><span className="w-2 h-2 rounded-full bg-[#F43F5E]" /> Critical</span>
              <span className="flex items-center gap-1.5"><span className="w-2 h-2 rounded-full bg-[#F59E0B]" /> Degraded</span>
              <span className="flex items-center gap-1.5"><span className="w-2 h-2 rounded-full bg-[#10B981]" /> Healthy</span>
            </div>
          </div>
        </section>

        {/* ===== Zone Breakdown + Heatmap ===== */}
        <div className="grid grid-cols-1 xl:grid-cols-12 gap-4">
          <div className="xl:col-span-5 bg-[#131B2E]/90 backdrop-blur-md border border-[#1E293B] rounded-2xl p-5">
            <h2 className="text-sm font-semibold text-white mb-1">Zone &amp; Area Breakdown</h2>
            <p className="text-xs text-slate-400 mb-4">Live per-zone health · click a zone to filter</p>
            <div className="space-y-3">
              {zoneStats.map((z) => {
                const active = selectedZone === z.zone;
                const worst = z.crit > 0 ? 'Critical' : z.deg > 0 ? 'Degraded' : 'Healthy';
                return (
                  <button
                    key={z.zone}
                    onClick={() => { setSelectedZone(active ? 'All Zones' : z.zone); setSelectedArea('All Areas'); }}
                    className={`w-full text-left p-3.5 rounded-xl border transition ${
                      active ? 'bg-cyan-500/5 border-cyan-500/40' : 'bg-[#0B0F19]/70 border-[#1E293B] hover:border-slate-600'
                    }`}
                  >
                    <div className="flex items-center justify-between">
                      <div className="flex items-center gap-2">
                        <span className="w-2 h-2 rounded-full" style={{ background: SEV_COLORS[worst] }} />
                        <span className="text-sm font-semibold text-white">{z.zone}</span>
                      </div>
                      <span className={`px-2 py-0.5 rounded-full text-[10px] font-mono-tech uppercase border ${getSeverityBadge(worst)}`}>{worst}</span>
                    </div>
                    <div className="mt-3 w-full h-1.5 rounded-full bg-[#0B0F19] overflow-hidden">
                      <div
                        className="h-full rounded-full"
                        style={{ width: `${(z.affected / Math.max(z.total, 1)) * 100}%`, background: SEV_COLORS[worst] }}
                      />
                    </div>
                    <div className="mt-4 grid grid-cols-2 gap-2 text-xs font-mono-tech">
                      <div className="p-2 rounded-lg bg-[#0B0F19]/70 border border-[#1E293B]">
                        <span className="text-[10px] text-slate-500 block">Avg RTT</span>
                        <span className="text-cyan-400">{z.avgLat} ms</span>
                      </div>
                      <div className="p-2 rounded-lg bg-[#0B0F19]/70 border border-[#1E293B]">
                        <span className="text-[10px] text-slate-500 block">Packet Loss</span>
                        <span className={z.avgLoss > 0.5 ? 'text-rose-400' : 'text-emerald-400'}>{z.avgLoss}%</span>
                      </div>
                    </div>
                    <div className="mt-3 flex items-center justify-between text-[11px] text-slate-400">
                      <span>{z.affected} of {z.total} sampled impacted</span>
                      <span className="text-cyan-400 font-medium">{active ? 'Clear' : 'Filter →'}</span>
                    </div>
                  </button>
                );
              })}
            </div>
          </div>

          <div className="xl:col-span-7 bg-[#131B2E]/90 backdrop-blur-md border border-[#1E293B] rounded-2xl p-5 flex flex-col">
            <div className="flex flex-wrap items-center justify-between gap-2 mb-4">
              <div>
                <h2 className="text-sm font-semibold text-white">Time-of-Day Incident Heatmap (07:00 – 18:00 SGT)</h2>
                <p className="text-xs text-slate-400">Click any cell to filter schools experiencing issues at that exact hour</p>
              </div>
              <div className="flex items-center gap-2 text-[10px] font-mono-tech text-slate-400">
                <span className="flex items-center gap-1"><span className="w-2.5 h-2.5 rounded bg-[#0B0F19] border border-[#1E293B]" /> 0</span>
                <span className="flex items-center gap-1"><span className="w-2.5 h-2.5 rounded bg-emerald-500/35" /> 1–2</span>
                <span className="flex items-center gap-1"><span className="w-2.5 h-2.5 rounded bg-amber-500/60" /> 3</span>
                <span className="flex items-center gap-1"><span className="w-2.5 h-2.5 rounded bg-rose-500/80" /> 4+</span>
              </div>
            </div>

            <div className="overflow-x-auto pb-2">
              <div className="min-w-[600px] space-y-2">
                {zones.map((z) => (
                  <div key={z} className="grid grid-cols-[64px_repeat(12,1fr)] gap-1 items-center">
                    <span className="text-[10px] font-mono-tech text-slate-400 pr-1">{z}</span>
                    {HOURS.map((h) => {
                      const cell = hoursData[z]?.[h];
                      const level = cell ? cell.level : 0;
                      const bg =
                        level === 3 ? 'bg-rose-500/80' :
                        level === 2 ? 'bg-amber-500/60' :
                        level === 1 ? 'bg-emerald-500/35' :
                        'bg-[#0B0F19] border border-[#1E293B]';
                      return (
                        <button
                          key={h}
                          title={`${z} ${h} · ${cell ? cell.cause : 'No degraded telemetry'}`}
                          onClick={() => {
                            if (selectedHourFilter === h) setSelectedHourFilter(null);
                            else { setSelectedHourFilter(h); setSelectedZone(z); }
                          }}
                          className={`h-7 rounded text-[9px] font-mono-tech flex items-center justify-center transition ${
                            selectedHourFilter === h ? 'ring-2 ring-cyan-400 ' : ''
                          } ${bg} ${level === 0 ? 'text-slate-700' : 'text-white/90'}`}
                        >
                          {cell ? cell.count : ''}
                        </button>
                      );
                    })}
                  </div>
                ))}
                <div className="grid grid-cols-[64px_repeat(12,1fr)] gap-1 items-center pt-1 border-t border-[#1E293B]">
                  <span className="text-[9px] font-mono-tech text-slate-500">SGT</span>
                  {HOURS.map((h) => (
                    <span key={h} className="text-[8px] font-mono-tech text-slate-500 text-center">{h.replace(':00', '')}</span>
                  ))}
                </div>
              </div>
            </div>
            <p className="mt-3 text-[10px] text-slate-500 font-mono-tech flex items-center gap-1.5">
              <Terminal className="w-3 h-3" /> degraded telemetry events per zone-hour over the selected {timeRange} window
            </p>
          </div>
        </div>

        {/* ===== Incident Log ===== */}
        <section className="bg-[#131B2E]/90 backdrop-blur-md border border-[#1E293B] rounded-2xl p-5">
          <div className="flex flex-wrap items-center justify-between gap-2 mb-4">
            <div>
              <h2 className="text-sm font-semibold text-white flex items-center gap-2"><BarChart3 className="w-4 h-4 text-cyan-400" /> School Network Incident Log</h2>
              <p className="text-xs text-slate-400">{filteredSchools.length} of {schools.length} schools · sorted by {sortConfig.key}</p>
            </div>
            {activeFilters > 0 && (
              <button
                onClick={resetFilters}
                className="flex items-center gap-1.5 px-3 py-1.5 rounded-lg text-xs font-medium text-slate-300 bg-[#0B0F19] border border-[#1E293B] hover:border-cyan-500/40 transition"
              >
                <Filter className="w-3 h-3" /> Reset Filters ({activeFilters})
              </button>
            )}
          </div>

          <div className="overflow-x-auto">
            <table className="w-full text-xs">
              <thead>
                <tr className="text-left text-[10px] font-mono-tech text-slate-500 uppercase tracking-wider border-b border-[#1E293B]">
                  <th className="py-2.5 pr-3 cursor-pointer select-none" onClick={() => handleSort('severity')}>Severity <SortIcon col="severity" /></th>
                  <th className="py-2.5 pr-3 cursor-pointer select-none" onClick={() => handleSort('name')}>School <SortIcon col="name" /></th>
                  <th className="py-2.5 pr-3 hidden md:table-cell">Zone</th>
                  <th className="py-2.5 pr-3 hidden lg:table-cell">Area</th>
                  <th className="py-2.5 pr-3 hidden md:table-cell">Issue Type</th>
                  <th className="py-2.5 pr-3 cursor-pointer select-none" onClick={() => handleSort('latency')}>Latency <SortIcon col="latency" /></th>
                  <th className="py-2.5 pr-3 cursor-pointer select-none" onClick={() => handleSort('loss')}>Loss <SortIcon col="loss" /></th>
                  <th className="py-2.5 pr-3 hidden lg:table-cell cursor-pointer select-none" onClick={() => handleSort('duration')}>Surfaced <SortIcon col="duration" /></th>
                  <th className="py-2.5 pr-3 hidden lg:table-cell">Duration</th>
                  <th className="py-2.5 pr-3">Status</th>
                </tr>
              </thead>
              <tbody>
                {filteredSchools.map((s) => (
                  <tr
                    key={s.id}
                    onClick={() => setDrawerSchool(s.id)}
                    className="border-b border-[#1E293B]/60 hover:bg-[#0B0F19]/60 cursor-pointer transition"
                  >
                    <td className="py-2.5 pr-3">
                      <span className={`px-2 py-0.5 rounded-full text-[10px] font-mono-tech uppercase border ${getSeverityBadge(s.severity)}`}>{s.severity}</span>
                    </td>
                    <td className="py-2.5 pr-3">
                      <div className="font-medium text-slate-100">{s.name}</div>
                      <div className="text-[10px] font-mono-tech text-slate-500">{s.code} · {s.level}</div>
                    </td>
                    <td className="py-2.5 pr-3 hidden md:table-cell text-slate-400">{s.zone}</td>
                    <td className="py-2.5 pr-3 hidden lg:table-cell text-slate-400">{s.area}</td>
                    <td className="py-2.5 pr-3 hidden md:table-cell">
                      <span className={s.severity === 'Healthy' ? 'text-emerald-400/80 text-[11px]' : 'text-amber-300 text-[11px]'}>{s.issueType}</span>
                    </td>
                    <td className={`py-2.5 pr-3 font-mono-tech ${s.latency > 45 ? 'text-rose-400' : s.latency > 25 ? 'text-amber-300' : 'text-emerald-400'}`}>{s.latency} ms</td>
                    <td className={`py-2.5 pr-3 font-mono-tech ${s.loss > 1 ? 'text-rose-400' : s.loss > 0.2 ? 'text-amber-300' : 'text-emerald-400'}`}>{s.loss}%</td>
                    <td className="py-2.5 pr-3 hidden lg:table-cell font-mono-tech text-slate-400">{s.surfacedAt}</td>
                    <td className="py-2.5 pr-3 hidden lg:table-cell font-mono-tech text-slate-400">{s.duration}</td>
                    <td className="py-2.5 pr-3">
                      <span className={`text-[11px] font-medium ${STATUS_STYLE[s.status] || 'text-slate-300'}`}>{s.status}</span>
                    </td>
                  </tr>
                ))}
                {filteredSchools.length === 0 && (
                  <tr><td colSpan={10} className="py-8 text-center text-slate-500 text-xs">No schools match the current filters</td></tr>
                )}
              </tbody>
            </table>
          </div>
        </section>
      </main>

      {/* ===== Slide-Over School Inspector Drawer ===== */}
      {activeDrawerData && (
        <div className="fixed inset-0 z-50 flex justify-end bg-black/60 backdrop-blur-sm" onClick={() => setDrawerSchool(null)}>
          <div
            className="w-full max-w-md bg-[#0D1322] border-l border-[#1E293B] h-full flex flex-col shadow-2xl overflow-y-auto"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="p-5 border-b border-[#1E293B] flex items-start justify-between gap-3 sticky top-0 bg-[#0D1322]/95 backdrop-blur-md z-10">
              <div>
                <div className="flex items-center gap-2">
                  <span className={`px-2 py-0.5 rounded-full text-[10px] font-mono-tech uppercase border ${getSeverityBadge(activeDrawerData.severity)}`}>{activeDrawerData.severity}</span>
                  <span className="text-[11px] font-mono-tech text-slate-400">{activeDrawerData.code}</span>
                </div>
                <h3 className="text-base font-semibold text-white mt-2">{activeDrawerData.name}</h3>
                <p className="text-xs text-slate-400 mt-0.5">{activeDrawerData.level} · {activeDrawerData.zone} Zone · {activeDrawerData.area}</p>
              </div>
              <button onClick={() => setDrawerSchool(null)} className="p-1.5 rounded-lg text-slate-400 hover:text-white hover:bg-slate-800 transition">
                <X className="w-4 h-4" />
              </button>
            </div>

            <div className="p-5 space-y-5 flex-1">
              <div className="grid grid-cols-2 gap-2.5 text-xs font-mono-tech">
                <div className="p-3 rounded-xl bg-[#131B2E] border border-[#1E293B]">
                  <span className="text-[10px] text-slate-500 block">IT Administrator</span>
                  <span className="text-slate-200 text-[11px]">{activeDrawerData.itOwner}</span>
                </div>
                <div className="p-3 rounded-xl bg-[#131B2E] border border-[#1E293B]">
                  <span className="text-[10px] text-slate-500 block">Access Points</span>
                  <span className="text-cyan-400">{activeDrawerData.degradedAps} degraded / {activeDrawerData.totalAps}</span>
                </div>
                <div className="p-3 rounded-xl bg-[#131B2E] border border-[#1E293B]">
                  <span className="text-[10px] text-slate-500 block">Surfaced At</span>
                  <span className="text-slate-200">{activeDrawerData.surfacedAt}</span>
                </div>
                <div className="p-3 rounded-xl bg-[#131B2E] border border-[#1E293B]">
                  <span className="text-[10px] text-slate-500 block">Current Status</span>
                  <span className="text-amber-300">{activeDrawerData.status}</span>
                </div>
              </div>

              <div className="p-4 rounded-xl bg-[#131B2E] border border-[#1E293B] space-y-4">
                <div>
                  <div className="flex justify-between text-xs mb-1">
                    <span className="text-slate-400">Latency (last 15 min)</span>
                    <span className="font-mono-tech text-cyan-400">{activeDrawerData.latency} ms</span>
                  </div>
                  <Sparkline data={activeDrawerData.history} color="#06B6D4" height={42} />
                </div>
                <div className="pt-2 border-t border-[#1E293B]">
                  <div className="flex justify-between text-xs mb-1">
                    <span className="text-slate-400">Packet Loss (last 15 min)</span>
                    <span className="font-mono-tech text-rose-400">{activeDrawerData.loss}%</span>
                  </div>
                  <Sparkline data={activeDrawerData.lossHistory} color="#F43F5E" height={42} />
                </div>
              </div>

              <div className="p-4 rounded-xl bg-amber-500/5 border border-amber-500/20">
                <div className="text-[11px] font-semibold uppercase tracking-wider text-amber-400 mb-1.5 flex items-center gap-1.5">
                  <Zap className="w-3.5 h-3.5" /> Suggested Root Cause
                </div>
                <p className="text-xs text-slate-300 leading-relaxed">{activeDrawerData.rootCause}</p>
              </div>

              {activeDrawerData.incidents.length > 0 && (
                <div className="p-4 rounded-xl bg-rose-500/5 border border-rose-500/20">
                  <div className="text-[11px] font-semibold uppercase tracking-wider text-rose-400 mb-2 flex items-center gap-1.5">
                    <AlertTriangle className="w-3.5 h-3.5" /> Service Desk Incidents
                  </div>
                  <div className="space-y-1.5">
                    {activeDrawerData.incidents.map((i) => (
                      <div key={i.id} className="flex items-center justify-between text-[11px] font-mono-tech">
                        <span className="text-slate-300">{i.id} · {i.category}</span>
                        <span className={i.resolvedAt === '—' ? 'text-rose-300' : 'text-emerald-300'}>{i.resolvedAt === '—' ? `open · ${i.priority}` : 'resolved'}</span>
                      </div>
                    ))}
                  </div>
                </div>
              )}

              <div>
                <h4 className="text-xs font-semibold text-white mb-3">Exact Issue Timeline (SGT)</h4>
                <div className="space-y-3 border-l border-[#1E293B] pl-4 ml-1">
                  {activeDrawerData.timeline.map((item, idx) => (
                    <div key={idx} className="relative">
                      <span className="w-2 h-2 rounded-full bg-cyan-400 absolute -left-[21px] top-1.5 ring-4 ring-[#0D1322]" />
                      <div className="text-[11px] font-mono-tech text-cyan-400">{item.time}</div>
                      <div className="text-xs text-slate-300 mt-0.5">{item.event}</div>
                    </div>
                  ))}
                </div>
              </div>
            </div>

            <div className="p-4 border-t border-[#1E293B] bg-[#0B0F19] flex items-center gap-2.5 sticky bottom-0">
              <button
                onClick={() => handleUpdateStatus(activeDrawerData.id, 'Acknowledged')}
                disabled={actionBusy}
                className="flex-1 flex items-center justify-center gap-1.5 py-2 rounded-xl text-xs font-medium bg-[#131B2E] hover:bg-slate-800 text-slate-200 border border-[#1E293B] transition disabled:opacity-50"
              >
                <Check className="w-3.5 h-3.5 text-emerald-400" /> Acknowledge
              </button>
              <button
                onClick={() => handleUpdateStatus(activeDrawerData.id, 'Escalated to Zone IT')}
                disabled={actionBusy}
                className="flex-1 flex items-center justify-center gap-1.5 py-2 rounded-xl text-xs font-medium bg-cyan-500 hover:bg-cyan-400 text-[#0B0F19] transition disabled:opacity-50"
              >
                <Send className="w-3.5 h-3.5" /> Escalate to Zone IT
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
