"""Self-contained Phase 6-9 EVision AI industrial 8-page dashboard UI."""

from __future__ import annotations

_CSS = r"""
:root {
  --bg: #05080d;
  --bg-2: rgba(13, 20, 31, 0.88);
  --card: rgba(17, 26, 40, 0.86);
  --card-solid: #111a28;
  --border: rgba(56, 86, 120, 0.36);
  --border-hi: rgba(0, 212, 255, 0.45);
  --cyan: #00d4ff;
  --emerald: #10b981;
  --amber: #f59e0b;
  --red: #ef4444;
  --violet: #a855f7;
  --text: #f8fafc;
  --muted: #94a3b8;
  --spring: cubic-bezier(0.22, 1, 0.36, 1);
}
* { box-sizing: border-box; font-family: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
html, body { margin: 0; min-height: 100%; background: var(--bg); color: var(--text); overflow-x: hidden; }
::-webkit-scrollbar { width: 7px; height: 7px; }
::-webkit-scrollbar-track { background: #070b12; }
::-webkit-scrollbar-thumb { background: rgba(56, 86, 120, 0.55); border-radius: 999px; }
::-webkit-scrollbar-thumb:hover { background: rgba(0, 212, 255, 0.55); }

#bg-canvas { position: fixed; inset: 0; width: 100%; height: 100%; z-index: 0; pointer-events: none; opacity: 0.85; transition: opacity .3s ease; }
.aurora-layer { position: fixed; inset: 0; z-index: 0; pointer-events: none; overflow: hidden; }
.aurora-blob { position: absolute; border-radius: 999px; filter: blur(95px); opacity: 0.22; animation: auroraDrift 18s ease-in-out infinite alternate; }
.aurora-blob.a { width: 520px; height: 520px; top: -140px; left: 8%; background: radial-gradient(circle, rgba(0, 212, 255, 0.55), transparent 70%); }
.aurora-blob.b { width: 460px; height: 460px; bottom: -160px; right: 6%; background: radial-gradient(circle, rgba(16, 185, 129, 0.42), transparent 70%); animation-delay: -7s; }
.aurora-blob.c { width: 340px; height: 340px; top: 38%; left: 52%; background: radial-gradient(circle, rgba(168, 85, 247, 0.24), transparent 72%); animation-delay: -12s; }
@keyframes auroraDrift {
  0% { transform: translate3d(0, 0, 0) scale(1); }
  100% { transform: translate3d(40px, -28px, 0) scale(1.12); }
}
body.fx-off #bg-canvas, body.fx-off .aurora-layer { opacity: 0.08; animation: none !important; }
body.fx-off * { animation-duration: 0.01ms !important; transition-duration: 0.01ms !important; }

.app { position: relative; z-index: 1; display: flex; min-height: 100vh; }

.sidebar {
  width: 252px;
  background: linear-gradient(180deg, rgba(11, 17, 27, 0.94), rgba(8, 12, 20, 0.97));
  backdrop-filter: blur(14px);
  border-right: 1px solid var(--border);
  display: flex;
  flex-direction: column;
  transition: width .24s var(--spring);
  flex-shrink: 0;
}
.sidebar.collapsed { width: 70px; }
.sidebar-head { padding: 15px 14px; display: flex; align-items: center; justify-content: space-between; border-bottom: 1px solid var(--border); gap: 8px; }
.brand-wrap { display: flex; align-items: center; gap: 11px; min-width: 0; }
.brand-orb {
  position: relative; width: 12px; height: 12px; border-radius: 50%;
  background: var(--cyan); box-shadow: 0 0 14px var(--cyan); flex-shrink: 0;
}
.brand-orb::after {
  content: ""; position: absolute; inset: -4px; border-radius: 50%;
  border: 1px solid rgba(0, 212, 255, 0.55); animation: sonar 2.4s ease-out infinite;
}
@keyframes sonar { 0% { transform: scale(0.8); opacity: 0.9; } 100% { transform: scale(2.1); opacity: 0; } }

.shiny-text {
  background: linear-gradient(110deg, #f8fafc 30%, #00d4ff 48%, #a5f3fc 52%, #f8fafc 70%);
  background-size: 220% 100%;
  -webkit-background-clip: text;
  background-clip: text;
  color: transparent;
  animation: shineSweep 5.5s linear infinite;
}
@keyframes shineSweep { 0% { background-position: 180% 0; } 100% { background-position: -40% 0; } }

.brand-title { font-weight: 800; font-size: 15.5px; letter-spacing: -0.02em; white-space: nowrap; }
.brand-sub { font-size: 10.5px; color: var(--muted); white-space: nowrap; letter-spacing: 0.02em; }
.sidebar.collapsed .brand-text, .sidebar.collapsed .nav-label, .sidebar.collapsed .nav-badge, .sidebar.collapsed .side-foot-text { display: none; }

.nav { padding: 10px; display: flex; flex-direction: column; gap: 4px; flex: 1; }
.nav-btn {
  position: relative; overflow: hidden;
  display: flex; align-items: center; gap: 10px; width: 100%;
  background: transparent; color: var(--muted); border: 1px solid transparent;
  padding: 9px 11px; border-radius: 9px; cursor: pointer; font-size: 13px; text-align: left;
  transition: transform .18s var(--spring), background .2s ease, border-color .2s ease, color .2s ease;
}
.nav-btn:hover { background: rgba(0, 212, 255, 0.08); color: var(--text); transform: translateX(2px); }
.nav-btn.active {
  background: linear-gradient(90deg, rgba(0, 212, 255, 0.16), rgba(0, 212, 255, 0.04));
  border-color: rgba(0, 212, 255, 0.42);
  color: var(--cyan); font-weight: 600;
  box-shadow: inset 3px 0 0 var(--cyan), 0 4px 16px rgba(0, 212, 255, 0.08);
}
.nav-ico { width: 20px; text-align: center; font-family: ui-monospace, monospace; font-size: 11.5px; flex-shrink: 0; opacity: 0.85; }
.nav-badge {
  margin-left: auto; font-size: 10.5px; font-weight: 700; padding: 1px 7px; border-radius: 999px;
  background: rgba(239, 68, 68, 0.22); border: 1px solid rgba(239, 68, 68, 0.48); color: #fca5a5;
  display: none;
}
.nav-badge.show { display: inline-block; }
.side-foot { padding: 12px 14px; border-top: 1px solid var(--border); font-size: 11px; color: var(--muted); }

.main { flex: 1; display: flex; flex-direction: column; min-width: 0; }
.topbar {
  background: rgba(11, 17, 27, 0.82);
  backdrop-filter: blur(14px);
  border-bottom: 1px solid var(--border);
  padding: 10px 18px;
  display: flex; flex-wrap: wrap; gap: 9px; align-items: center; justify-content: space-between;
  position: sticky; top: 0; z-index: 25;
}
.top-left, .top-right { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
input, select {
  background: rgba(5, 8, 13, 0.86); border: 1px solid var(--border); color: var(--text);
  border-radius: 8px; padding: 6px 10px; font-size: 12.5px;
  transition: border-color .2s ease, box-shadow .2s ease;
}
input:focus, select:focus { outline: none; border-color: var(--cyan); box-shadow: 0 0 0 3px rgba(0, 212, 255, 0.14); }

.btn {
  position: relative; overflow: hidden;
  background: rgba(20, 30, 46, 0.92); border: 1px solid var(--border); color: var(--text);
  padding: 6.5px 12px; border-radius: 8px; font-size: 12.5px; cursor: pointer; font-weight: 500;
  transition: transform .16s var(--spring), border-color .18s ease, box-shadow .2s ease, color .18s ease, background .18s ease;
  user-select: none;
}
.btn:hover:not(:disabled) { border-color: var(--cyan); color: var(--cyan); transform: translateY(-1px); box-shadow: 0 6px 18px rgba(0, 212, 255, 0.12); }
.btn:active:not(:disabled) { transform: scale(0.96); }
.btn:disabled { opacity: 0.45; cursor: not-allowed; }
.btn.primary { background: rgba(0, 212, 255, 0.14); border-color: rgba(0, 212, 255, 0.5); color: var(--cyan); }
.btn.emerald { background: rgba(16, 185, 129, 0.14); border-color: rgba(16, 185, 129, 0.5); color: var(--emerald); }
.btn.amber { background: rgba(245, 158, 11, 0.14); border-color: rgba(245, 158, 11, 0.5); color: var(--amber); }
.btn.red { background: rgba(239, 68, 68, 0.14); border-color: rgba(239, 68, 68, 0.5); color: var(--red); }
.ripple {
  position: absolute; border-radius: 50%; background: rgba(0, 212, 255, 0.38);
  transform: scale(0); animation: rippleAnim .52s ease-out forwards; pointer-events: none;
}
@keyframes rippleAnim { to { transform: scale(3.4); opacity: 0; } }

.seg-bar { display: inline-flex; background: rgba(5, 8, 13, 0.85); border: 1px solid var(--border); border-radius: 8px; padding: 2px; gap: 2px; }
.seg-btn {
  background: transparent; border: none; color: var(--muted); padding: 4px 8px; border-radius: 6px;
  font-size: 11.5px; font-weight: 600; cursor: pointer; font-family: ui-monospace, monospace;
  transition: all .18s var(--spring);
}
.seg-btn:hover { color: var(--text); }
.seg-btn.active { background: rgba(0, 212, 255, 0.18); color: var(--cyan); box-shadow: inset 0 0 0 1px rgba(0, 212, 255, 0.4); }

.pill {
  display: inline-flex; align-items: center; gap: 6px; padding: 4px 10px; border-radius: 999px;
  font-size: 11px; border: 1px solid var(--border); background: rgba(6, 10, 16, 0.88);
  font-family: ui-monospace, monospace; letter-spacing: 0.02em;
}
.pill .status-dot { width: 7px; height: 7px; border-radius: 50%; background: currentColor; box-shadow: 0 0 8px currentColor; }
.pill.ok { border-color: rgba(16, 185, 129, 0.5); color: var(--emerald); }
.pill.warn { border-color: rgba(245, 158, 11, 0.5); color: var(--amber); }
.pill.bad { border-color: rgba(239, 68, 68, 0.55); color: var(--red); }
.pill.cyan { border-color: rgba(0, 212, 255, 0.45); color: var(--cyan); }

@keyframes bellShake { 0%,100%{transform:rotate(0)} 20%{transform:rotate(12deg)} 40%{transform:rotate(-10deg)} 60%{transform:rotate(7deg)} 80%{transform:rotate(-4deg)} }
.bell-shake { animation: bellShake .55s ease-in-out; }

.conn-banner {
  margin: 12px 18px 0; padding: 10px 14px; border-radius: 10px; font-size: 12.5px;
  display: flex; align-items: center; justify-content: space-between; gap: 10px;
  border: 1px solid rgba(245, 158, 11, 0.5); background: rgba(245, 158, 11, 0.1); color: #fde68a;
}
.conn-banner.error { border-color: rgba(239, 68, 68, 0.6); background: rgba(239, 68, 68, 0.12); color: #fecaca; }
.conn-banner.hidden { display: none; }

.content { padding: 18px; max-width: 1480px; width: 100%; margin: 0 auto; }
.page { display: none; }
.page.active { display: block; }
@keyframes pageSlideUp { from { opacity: 0; transform: translateY(10px); } to { opacity: 1; transform: translateY(0); } }
.page.page-enter .card { animation: pageSlideUp .28s var(--spring) both; }
.page.page-enter .kpi-grid .card:nth-child(2) { animation-delay: 25ms; }
.page.page-enter .kpi-grid .card:nth-child(3) { animation-delay: 50ms; }
.page.page-enter .kpi-grid .card:nth-child(4) { animation-delay: 75ms; }

.kpi-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(168px, 1fr)); gap: 12px; margin-bottom: 16px; }
.card-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(265px, 1fr)); gap: 14px; margin-bottom: 16px; }
.two-col { display: grid; grid-template-columns: repeat(auto-fit, minmax(380px, 1fr)); gap: 14px; margin-bottom: 16px; }

.card {
  position: relative; overflow: hidden;
  background: linear-gradient(165deg, rgba(20, 31, 46, 0.9), rgba(11, 17, 27, 0.94));
  backdrop-filter: blur(12px);
  border: 1px solid var(--border);
  border-radius: 12px; padding: 14px 16px;
  transition: border-color .22s ease, box-shadow .24s var(--spring), transform .24s var(--spring);
}
.card::before {
  content: ""; position: absolute; inset: 0; pointer-events: none; opacity: 0;
  background: radial-gradient(300px circle at var(--mx, -200px) var(--my, -200px), rgba(0, 212, 255, 0.13), transparent 65%);
  transition: opacity .25s ease;
}
.card:hover::before { opacity: 1; }
.card:hover { border-color: rgba(0, 212, 255, 0.42); box-shadow: 0 10px 30px rgba(0, 0, 0, 0.35); }
.card.selected { border-color: var(--cyan); box-shadow: 0 0 0 1px rgba(0, 212, 255, 0.3), 0 0 28px rgba(0, 212, 255, 0.14); }
.card.tilt-card { transform: perspective(900px) rotateX(var(--rx, 0deg)) rotateY(var(--ry, 0deg)) translateZ(0); will-change: transform; }

.hero-hud {
  display: grid; grid-template-columns: 1.4fr 1fr; gap: 16px; align-items: center;
  margin-bottom: 16px;
  background: linear-gradient(135deg, rgba(14, 24, 39, 0.94), rgba(8, 13, 22, 0.96));
  border: 1px solid rgba(0, 212, 255, 0.28);
}
.hero-hud::after {
  content: ""; position: absolute; inset: 0; pointer-events: none;
  background: linear-gradient(90deg, transparent 0%, rgba(0, 212, 255, 0.06) 50%, transparent 100%);
  transform: translateX(-100%); animation: gridScan 6.5s ease-in-out infinite;
}
@keyframes gridScan { 0%, 100% { transform: translateX(-100%); } 50% { transform: translateX(100%); } }
.pipeline-track { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; margin-top: 10px; }
.pipe-node {
  display: inline-flex; align-items: center; gap: 5px; padding: 4px 9px; border-radius: 7px;
  font-size: 11px; font-family: ui-monospace, monospace;
  background: rgba(5, 8, 13, 0.85); border: 1px solid rgba(0, 212, 255, 0.28); color: #cbd5e1;
}
.pipe-arrow { color: var(--cyan); font-size: 11px; opacity: 0.75; }

.card-h { display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-bottom: 10px; }
.card-title { font-size: 14px; font-weight: 600; margin: 0; letter-spacing: -0.01em; }
.kpi-lbl { font-size: 10.5px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.07em; }
.kpi-val { font-size: 24px; font-weight: 800; margin-top: 5px; font-variant-numeric: tabular-nums; transition: color .2s ease; }
.kpi-val.num-bump { color: var(--cyan); text-shadow: 0 0 14px rgba(0, 212, 255, 0.35); }
.kpi-sub { font-size: 11px; color: var(--muted); margin-top: 4px; font-family: ui-monospace, monospace; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.kv { display: grid; grid-template-columns: 1fr auto; gap: 6px 12px; font-size: 12.5px; }
.kv .k { color: var(--muted); }
.kv .v { font-weight: 600; font-variant-numeric: tabular-nums; text-align: right; }

table { width: 100%; border-collapse: collapse; font-size: 12.5px; }
th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid rgba(56, 86, 120, 0.28); }
th { color: var(--muted); font-size: 10.5px; text-transform: uppercase; letter-spacing: 0.06em; }
tbody tr { transition: background .16s ease; }
tbody tr:hover { background: rgba(0, 212, 255, 0.05); }
@keyframes rowFlash { 0% { background: rgba(0, 212, 255, 0.22); } 100% { background: transparent; } }
tbody tr.row-flash { animation: rowFlash 1.1s ease-out; }

.chart-box { position: relative; width: 100%; height: 215px; background: rgba(5, 8, 13, 0.84); border: 1px solid var(--border); border-radius: 9px; padding: 8px; }
.chart-tooltip {
  position: absolute; pointer-events: none; z-index: 10; display: none;
  background: rgba(8, 13, 22, 0.96); border: 1px solid var(--cyan); border-radius: 7px;
  padding: 6px 9px; font-size: 11px; font-family: ui-monospace, monospace; color: var(--text);
  box-shadow: 0 8px 24px rgba(0, 0, 0, 0.55); white-space: nowrap;
}
.empty-box { border: 1px dashed var(--border); border-radius: 10px; padding: 28px; text-align: center; color: var(--muted); font-size: 13px; background: rgba(11, 17, 27, 0.72); }

.notif-drawer {
  position: fixed; right: 16px; top: 62px; width: 380px; max-height: 76vh; overflow: auto;
  background: rgba(12, 19, 30, 0.96); backdrop-filter: blur(16px);
  border: 1px solid var(--cyan); border-radius: 12px; padding: 14px; z-index: 50; display: none;
  box-shadow: 0 22px 48px rgba(0, 0, 0, 0.7);
}
.notif-drawer.open { display: block; animation: pageSlideUp .2s var(--spring); }

.chat-log { max-height: 360px; overflow-y: auto; display: flex; flex-direction: column; gap: 10px; margin-bottom: 12px; }
.msg { padding: 11px 13px; border-radius: 10px; border: 1px solid var(--border); background: rgba(6, 10, 16, 0.82); font-size: 13px; line-height: 1.55; animation: pageSlideUp .2s var(--spring); }
.msg.user { border-color: rgba(0, 212, 255, 0.45); background: rgba(0, 212, 255, 0.08); }
.thought-line { display: flex; align-items: center; gap: 8px; font-size: 11.5px; color: var(--cyan); font-family: ui-monospace, monospace; padding: 6px 0; }
.thought-dots span { display: inline-block; width: 5px; height: 5px; border-radius: 50%; background: var(--cyan); margin-right: 3px; animation: pulseDot 1s infinite ease-in-out; }
.thought-dots span:nth-child(2) { animation-delay: .15s; }
.thought-dots span:nth-child(3) { animation-delay: .3s; }
@keyframes pulseDot { 0%, 80%, 100% { opacity: 0.25; transform: scale(0.8); } 40% { opacity: 1; transform: scale(1.2); } }

pre { margin: 0; font-size: 11.5px; font-family: ui-monospace, monospace; background: rgba(5, 8, 13, 0.88); border: 1px solid var(--border); padding: 10px; border-radius: 8px; overflow-x: auto; color: #cbd5e1; }
.bar-track { height: 8px; border-radius: 999px; background: rgba(5, 8, 13, 0.9); border: 1px solid var(--border); overflow: hidden; }
.bar-fill { height: 100%; background: linear-gradient(90deg, var(--cyan), var(--emerald)); transition: width .35s var(--spring); }
.row-actions { display: flex; flex-wrap: wrap; gap: 6px; align-items: center; }

.toast-stack { position: fixed; right: 18px; bottom: 18px; z-index: 60; display: flex; flex-direction: column; gap: 8px; max-width: 350px; pointer-events: none; }
.toast {
  pointer-events: auto; padding: 10px 14px; border-radius: 10px;
  background: rgba(12, 19, 30, 0.96); backdrop-filter: blur(12px);
  border: 1px solid var(--cyan); box-shadow: 0 12px 30px rgba(0, 0, 0, 0.55);
  font-size: 12.5px; animation: toastIn .24s var(--spring);
}
.toast.ok { border-color: rgba(16, 185, 129, 0.65); }
.toast.warn { border-color: rgba(245, 158, 11, 0.65); }
.toast.bad { border-color: rgba(239, 68, 68, 0.7); }
.toast-title { font-weight: 700; margin-bottom: 2px; }
.toast-sub { font-size: 11px; color: var(--muted); font-family: ui-monospace, monospace; }
@keyframes toastIn { from { opacity: 0; transform: translateX(24px) scale(0.95); } to { opacity: 1; transform: translateX(0) scale(1); } }

@media (max-width: 900px) { .hero-hud { grid-template-columns: 1fr; } }
@media (max-width: 780px) {
  .sidebar { width: 70px; }
  .sidebar .brand-text, .sidebar .nav-label, .sidebar .nav-badge, .sidebar .side-foot-text { display: none; }
  .two-col { grid-template-columns: 1fr; }
}
@media (prefers-reduced-motion: reduce) {
  #bg-canvas, .aurora-layer { display: none; }
  *, *::before, *::after { animation-duration: 0.01ms !important; transition-duration: 0.01ms !important; }
}
"""

_HTML_BODY = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>EVision AI — EV Battery & Charging Intelligence</title>
<style>__CSS__</style>
</head>
<body>
<canvas id="bg-canvas" aria-hidden="true"></canvas>
<div class="aurora-layer" aria-hidden="true">
  <div class="aurora-blob a"></div>
  <div class="aurora-blob b"></div>
  <div class="aurora-blob c"></div>
</div>

<div class="app">
  <aside id="sidebar" class="sidebar">
    <div class="sidebar-head">
      <div class="brand-wrap">
        <span class="brand-orb"></span>
        <div class="brand-text">
          <div class="brand-title shiny-text">EVision AI</div>
          <div class="brand-sub">EV Battery &amp; Charging Intelligence</div>
        </div>
      </div>
      <button class="btn" id="toggle-side" title="Toggle sidebar" aria-label="Toggle sidebar">&#9776;</button>
    </div>
    <nav class="nav" id="nav-list">
      <button class="nav-btn active" data-page="overview"><span class="nav-ico">01</span><span class="nav-label">Overview</span></button>
      <button class="nav-btn" data-page="fleet"><span class="nav-ico">02</span><span class="nav-label">Fleet Monitoring</span></button>
      <button class="nav-btn" data-page="battery"><span class="nav-ico">03</span><span class="nav-label">Battery Intelligence</span></button>
      <button class="nav-btn" data-page="charging"><span class="nav-ico">04</span><span class="nav-label">Charging Intelligence</span></button>
      <button class="nav-btn" data-page="maintenance"><span class="nav-ico">05</span><span class="nav-label">Predictive Maintenance</span><span id="nav-alert-badge" class="nav-badge">0</span></button>
      <button class="nav-btn" data-page="analytics"><span class="nav-ico">06</span><span class="nav-label">Analytics</span></button>
      <button class="nav-btn" data-page="assistant"><span class="nav-ico">07</span><span class="nav-label">AI Assistant</span></button>
      <button class="nav-btn" data-page="settings"><span class="nav-ico">08</span><span class="nav-label">Settings &amp; Demo</span></button>
    </nav>
    <div class="side-foot">
      <div class="side-foot-text">Synthetic Telemetry Only &bull; Condense Streaming</div>
    </div>
  </aside>

  <div class="main">
    <header class="topbar">
      <div class="top-left">
        <select id="global-vehicle" aria-label="Select vehicle"></select>
        <input id="global-search" type="search" placeholder="Search vehicles, alerts, faults..." aria-label="Global search" />
        <select id="window-filter" aria-label="Time filter" style="display:none">
          <option value="1">Last 1 minute</option>
          <option value="5">Last 5 minutes</option>
          <option value="15" selected>Last 15 minutes</option>
          <option value="60">Last 1 hour</option>
        </select>
        <div class="seg-bar" id="window-seg" role="group" aria-label="Time filter presets">
          <button type="button" class="seg-btn" data-win="1" onclick="setWindowPreset(1)">1m</button>
          <button type="button" class="seg-btn" data-win="5" onclick="setWindowPreset(5)">5m</button>
          <button type="button" class="seg-btn active" data-win="15" onclick="setWindowPreset(15)">15m</button>
          <button type="button" class="seg-btn" data-win="60" onclick="setWindowPreset(60)">1h</button>
        </div>
      </div>
      <div class="top-right">
        <span id="top-synth" class="pill cyan"><span class="status-dot"></span>SYNTHETIC</span>
        <span id="top-conn" class="pill warn"><span class="status-dot"></span>STREAM: INIT</span>
        <span id="top-sim" class="pill warn"><span class="status-dot"></span>SIM: CHECKING</span>
        <span id="top-sse" class="pill warn"><span class="status-dot"></span>SSE: INIT</span>
        <button id="fx-toggle" class="btn" onclick="toggleFx()" title="Toggle background and motion effects">FX: ON</button>
        <button id="notif-btn" class="btn">Alerts (<span id="notif-count">0</span>)</button>
        <button id="settings-shortcut" class="btn">Settings</button>
      </div>
    </header>

    <div id="conn-banner" class="conn-banner">
      <span id="conn-banner-text">Connecting to EVision AI Condense streaming backend...</span>
      <button class="btn" onclick="retryConnection()">Retry Now</button>
    </div>

    <div id="notif-drawer" class="notif-drawer" role="dialog" aria-label="Notification Center">
      <div class="card-h">
        <strong>Active Alerts</strong>
        <button class="btn" id="close-notif">Close</button>
      </div>
      <div id="notif-list"></div>
    </div>

    <main class="content">
      <!-- 1. OVERVIEW -->
      <section id="page-overview" class="page active">
        <div id="ov-hero" class="card hero-hud"></div>
        <div class="kpi-grid" id="overview-kpis"></div>
        <div class="two-col">
          <div class="card">
            <div class="card-h"><h2 class="card-title">Fleet SOC Trend</h2><span id="ov-win" class="pill cyan">15m window</span></div>
            <div id="ov-chart-soc" class="chart-box"></div>
          </div>
          <div class="card">
            <div class="card-h"><h2 class="card-title">Battery Condition Distribution</h2><span class="pill ok">Estimated SOH Classes</span></div>
            <div id="ov-dist"></div>
            <div style="margin-top:14px">
              <div class="card-h"><h2 class="card-title">Recent Alerts</h2><span class="pill warn">Live Suppression</span></div>
              <div id="ov-alerts"></div>
            </div>
          </div>
        </div>
        <div class="card">
          <div class="card-h"><h2 class="card-title">Fleet Condition &amp; Stream Summary</h2><span class="pill cyan">Processed Stream</span></div>
          <div style="overflow-x:auto">
            <table>
              <thead><tr><th>Vehicle</th><th>Profile</th><th>SOC</th><th>SOH / Class</th><th>Temp</th><th>Voltage / Current</th><th>Range</th><th>Risk</th><th>Action</th></tr></thead>
              <tbody id="ov-table"></tbody>
            </table>
          </div>
        </div>
      </section>

      <!-- 2. FLEET MONITORING -->
      <section id="page-fleet" class="page">
        <div class="card" style="margin-bottom:14px">
          <div class="card-h">
            <h2 class="card-title">Simulator &amp; Ingestion Controls</h2>
            <div class="row-actions" id="sim-controls-row"></div>
          </div>
          <div class="row-actions" style="margin-bottom:8px" id="sim-scenario-row">
            <select id="ctrl-target-vid" aria-label="Target vehicle">
              <option value="EV_001">EV_001</option>
              <option value="EV_002" selected>EV_002</option>
              <option value="EV_003">EV_003</option>
              <option value="EV_004">EV_004</option>
              <option value="EV_005">EV_005</option>
            </select>
            <select id="ctrl-scenario" aria-label="Scenario preset">
              <option value="overheating">Thermal Stress / Overheating</option>
              <option value="voltage_drop">Voltage Drop</option>
              <option value="excessive_current">Excessive Current</option>
              <option value="cell_imbalance">Cell Imbalance</option>
              <option value="low_battery">Low Battery</option>
              <option value="degraded">Degraded Battery</option>
              <option value="charging">Active Charging</option>
              <option value="healthy">Restore Healthy Baseline</option>
            </select>
            <button class="btn primary" onclick="applySelectedScenario()">Inject Scenario</button>
          </div>
          <div class="kpi-sub" id="sim-status-line" style="white-space:normal">Checking simulator service status...</div>
        </div>
        <div id="fleet-cards" class="card-grid"></div>
        <div id="fleet-detail" class="card" style="margin-bottom:14px"></div>
        <div class="card">
          <div class="card-h">
            <h2 class="card-title">Live Event Stream Monitor</h2>
            <div class="row-actions">
              <select id="ev-filter-vid"><option value="">All Vehicles</option></select>
              <select id="ev-filter-type"><option value="all">All Event Types</option><option value="valid">Valid</option><option value="invalid">Invalid</option><option value="duplicate">Duplicate</option></select>
            </div>
          </div>
          <div style="overflow-x:auto">
            <table>
              <thead><tr><th>Timestamp</th><th>Vehicle</th><th>Event Type</th><th>SOC</th><th>Temperature</th><th>Status</th></tr></thead>
              <tbody id="event-stream-body"></tbody>
            </table>
          </div>
        </div>
      </section>

      <!-- 3. BATTERY INTELLIGENCE -->
      <section id="page-battery" class="page">
        <div class="two-col" id="battery-top"></div>
        <div class="two-col">
          <div class="card"><div class="card-h"><h2 class="card-title">Battery Temperature History</h2></div><div id="bat-chart-temp" class="chart-box"></div></div>
          <div class="card"><div class="card-h"><h2 class="card-title">Pack Voltage History</h2></div><div id="bat-chart-volt" class="chart-box"></div></div>
        </div>
        <div class="two-col">
          <div class="card" id="battery-cells"></div>
          <div class="card" id="battery-rul"></div>
        </div>
      </section>

      <!-- 4. CHARGING INTELLIGENCE -->
      <section id="page-charging" class="page">
        <div class="two-col">
          <div class="card" id="charging-controls-card"></div>
          <div class="card" id="charging-rec-card"></div>
        </div>
        <div class="two-col">
          <div class="card" id="charging-sessions-card"></div>
          <div class="card"><div class="card-h"><h2 class="card-title">Energy Consumption Trend (kWh/100km)</h2></div><div id="chg-chart-energy" class="chart-box"></div></div>
        </div>
      </section>

      <!-- 5. PREDICTIVE MAINTENANCE -->
      <section id="page-maintenance" class="page">
        <div class="two-col">
          <div class="card" id="maint-risk-card"></div>
          <div class="card" id="maint-faults-card"></div>
        </div>
        <div class="two-col">
          <div class="card" id="maint-alerts-card"></div>
          <div class="card" id="maint-history-card"></div>
        </div>
      </section>

      <!-- 6. ANALYTICS -->
      <section id="page-analytics" class="page">
        <div class="kpi-grid" id="analytics-kpis"></div>
        <div class="two-col">
          <div class="card"><div class="card-h"><h2 class="card-title">SOC Over Time (%)</h2></div><div id="ana-soc" class="chart-box"></div></div>
          <div class="card"><div class="card-h"><h2 class="card-title">Battery Current Over Time (A)</h2></div><div id="ana-curr" class="chart-box"></div></div>
        </div>
        <div class="two-col">
          <div class="card"><div class="card-h"><h2 class="card-title">Pack Voltage Over Time (V)</h2></div><div id="ana-volt" class="chart-box"></div></div>
          <div class="card"><div class="card-h"><h2 class="card-title">Energy Consumption Over Time</h2></div><div id="ana-eng" class="chart-box"></div></div>
        </div>
      </section>

      <!-- 7. AI ASSISTANT -->
      <section id="page-assistant" class="page">
        <div class="two-col">
          <div class="card">
            <div class="card-h"><h2 class="card-title">EVision AI Decision Intelligence Assistant</h2><span id="ai-mode" class="pill cyan">Rule + Provenance</span></div>
            <div class="row-actions" style="margin-bottom:10px" id="ai-suggestions"></div>
            <div id="chat-log" class="chat-log"></div>
            <div id="ai-thinking" class="thought-line" style="display:none"><div class="thought-dots"><span></span><span></span><span></span></div><span>Inspecting live Condense telemetry &amp; fault provenance...</span></div>
            <div class="row-actions">
              <input id="ai-input" style="flex:1" placeholder="Ask about fleet health, overheating, charging schedule, risk..." />
              <button class="btn primary" id="ai-send">Ask Assistant</button>
            </div>
          </div>
          <div class="card">
            <div class="card-h">
              <h2 class="card-title">Explainable Evidence &amp; Provenance</h2>
              <button class="btn" onclick="copyProvenance()">Copy JSON</button>
            </div>
            <pre id="ai-provenance">Ask a question to inspect Measured Telemetry vs Calculated Metrics vs Simulated ML vs Rule-Based Recommendations.</pre>
          </div>
        </div>
      </section>

      <!-- 8. SETTINGS & DEMO -->
      <section id="page-settings" class="page">
        <div class="two-col">
          <div class="card" id="demo-card"></div>
          <div class="card" id="settings-card"></div>
        </div>
        <div class="card" id="security-card"></div>
      </section>
    </main>
  </div>
</div>

<div id="toast-stack" class="toast-stack" aria-live="polite"></div>

<script>
const state = {
  snap: null, page: 'overview', vehicle: 'ALL', windowMin: 15, search: '', demoStep: 0,
  fxEnabled: true, prevNums: {}, lastAlertCount: 0, seenEvents: new Set(), chartSeries: {}, lastTotalEvents: 0,
  sseState: 'init', sseDelayMs: 1000, es: null, fetchError: null
};
const SUGGESTED = [
  'Which vehicle has the lowest battery health?',
  'Which vehicle needs maintenance first?',
  'Why is this battery overheating?',
  'Which vehicle should charge first?',
  'What is the estimated charging cost?',
  'Which vehicle has the highest risk?',
  'How much battery degradation is estimated?',
  'What is the best charging recommendation?'
];
const DEMO_STEPS = [
  { page: 'fleet', title: '1. Start 5-Vehicle Simulator', action: { cmd: 'start' } },
  { page: 'overview', title: '2. Confirm 5 Vehicles Streaming', action: null },
  { page: 'battery', title: '3. Inspect Battery Intelligence', focusVehicle: 'EV_004' },
  { page: 'fleet', title: '4. Trigger EV_002 Overheating Anomaly', action: { cmd: 'trigger_scenario', scenario: 'overheating', vehicle_id: 'EV_002' }, focusVehicle: 'EV_002' },
  { page: 'maintenance', title: '5. Verify Thermal Alert Generated', focusVehicle: 'EV_002' },
  { page: 'charging', title: '6. Open Smart Charging Intelligence', focusVehicle: 'EV_003' },
  { page: 'charging', title: '7. Compare Off-Peak Tariff Cost Optimization', focusVehicle: 'EV_005' },
  { page: 'maintenance', title: '8. Review Predictive Maintenance Priority Queue', focusVehicle: 'EV_004' },
  { page: 'assistant', title: '9. Ask AI Assistant About EV_002 Overheating', ask: 'Why is EV_002 overheating?' },
  { page: 'analytics', title: '10. Verify End-to-End Telemetry Provenance', action: null }
];

const q = (id) => document.getElementById(id);
const esc = (v) => String(v ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const postJson = async (url, payload) => {
  const res = await fetch(url, { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(payload) });
  let data = {};
  try { data = await res.json(); } catch {}
  return { httpStatus: res.status, httpOk: res.ok, ...data };
};

const showToast = (title, detail = '', tone = 'cyan') => {
  const stack = q('toast-stack');
  if (!stack) return;
  const el = document.createElement('div');
  el.className = `toast ${tone}`;
  el.innerHTML = `<div class="toast-title">${esc(title)}</div>${detail ? `<div class="toast-sub">${esc(detail)}</div>` : ''}`;
  stack.appendChild(el);
  while (stack.children.length > 4) stack.removeChild(stack.firstChild);
  setTimeout(() => { el.style.opacity = '0'; el.style.transform = 'translateX(20px)'; setTimeout(() => el.remove(), 220); }, 3200);
};

let bgRipples = [];
const triggerBgPulse = (color = '#00d4ff', xFrac = 0.5, yFrac = 0.35) => {
  if (!state.fxEnabled) return;
  bgRipples.push({ xFrac, yFrac, r: 10, maxR: 520, alpha: 0.45, color });
  if (bgRipples.length > 6) bgRipples.shift();
};

const initAmbientCanvas = () => {
  const canvas = q('bg-canvas');
  if (!canvas || !canvas.getContext) return;
  const ctx = canvas.getContext('2d');
  let w = 0, h = 0, mx = -9999, my = -9999;
  const resize = () => {
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    w = window.innerWidth; h = window.innerHeight;
    canvas.width = w * dpr; canvas.height = h * dpr;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  };
  window.addEventListener('resize', resize);
  document.addEventListener('pointermove', (e) => { mx = e.clientX; my = e.clientY; }, { passive: true });
  resize();

  const step = () => {
    if (!document.hidden && state.fxEnabled && !window.matchMedia('(prefers-reduced-motion: reduce)').matches) {
      ctx.clearRect(0, 0, w, h);
      const gap = 34;
      for (let x = 16; x < w; x += gap) {
        for (let y = 16; y < h; y += gap) {
          const dx = x - mx, dy = y - my;
          const dist = Math.hypot(dx, dy);
          let alpha = 0.14, rad = 1.15;
          if (dist < 160) {
            const k = 1 - dist / 160;
            alpha += k * 0.45;
            rad += k * 1.4;
          }
          for (const rp of bgRipples) {
            const rx = rp.xFrac * w, ry = rp.yFrac * h;
            const dR = Math.abs(Math.hypot(x - rx, y - ry) - rp.r);
            if (dR < 38) alpha = Math.max(alpha, (1 - dR / 38) * rp.alpha * 0.85);
          }
          ctx.fillStyle = `rgba(0, 212, 255, ${alpha.toFixed(3)})`;
          ctx.beginPath();
          ctx.arc(x, y, rad, 0, Math.PI * 2);
          ctx.fill();
        }
      }
      for (let i = bgRipples.length - 1; i >= 0; i--) {
        const rp = bgRipples[i];
        rp.r += 7.5;
        rp.alpha *= 0.965;
        if (rp.r > rp.maxR || rp.alpha < 0.02) bgRipples.splice(i, 1);
      }
    }
    requestAnimationFrame(step);
  };
  requestAnimationFrame(step);
};

const initInteractiveSurfaces = () => {
  document.addEventListener('pointermove', (e) => {
    if (!state.fxEnabled) return;
    const card = e.target.closest?.('.card');
    if (!card) return;
    const rect = card.getBoundingClientRect();
    const x = e.clientX - rect.left, y = e.clientY - rect.top;
    card.style.setProperty('--mx', `${x.toFixed(1)}px`);
    card.style.setProperty('--my', `${y.toFixed(1)}px`);
    if (card.classList.contains('tilt-card')) {
      const rx = ((0.5 - y / Math.max(1, rect.height)) * 6).toFixed(2);
      const ry = ((x / Math.max(1, rect.width) - 0.5) * 6).toFixed(2);
      card.style.setProperty('--rx', `${rx}deg`);
      card.style.setProperty('--ry', `${ry}deg`);
    }
  }, { passive: true });

  document.addEventListener('pointerout', (e) => {
    const card = e.target.closest?.('.tilt-card');
    if (card && !card.contains(e.relatedTarget)) {
      card.style.setProperty('--rx', '0deg');
      card.style.setProperty('--ry', '0deg');
    }
  });

  document.addEventListener('click', (e) => {
    const btn = e.target.closest?.('.btn, .nav-btn');
    if (!btn || btn.disabled) return;
    const rect = btn.getBoundingClientRect();
    const r = document.createElement('span');
    r.className = 'ripple';
    const size = Math.max(rect.width, rect.height);
    r.style.width = r.style.height = `${size}px`;
    r.style.left = `${(e.clientX || rect.left + rect.width / 2) - rect.left - size / 2}px`;
    r.style.top = `${(e.clientY || rect.top + rect.height / 2) - rect.top - size / 2}px`;
    btn.appendChild(r);
    setTimeout(() => r.remove(), 540);
  });
};

const switchPage = (name) => {
  state.page = name;
  document.querySelectorAll('.nav-btn').forEach(b => b.classList.toggle('active', b.dataset.page === name));
  document.querySelectorAll('.page').forEach(p => {
    const isTarget = p.id === `page-${name}`;
    p.classList.toggle('active', isTarget);
    p.classList.remove('page-enter');
    if (isTarget) {
      void p.offsetWidth;
      p.classList.add('page-enter');
    }
  });
  triggerBgPulse('#00d4ff', 0.45, 0.25);
  renderAll();
};

const renderKpiGrid = (containerId, items) => {
  const el = q(containerId);
  if (!el) return;
  el.innerHTML = items.map(([l, v, sub]) => {
    const key = `${containerId}:${l}`;
    const num = typeof v === 'number' ? v : (String(v).endsWith('%') ? parseFloat(v) : NaN);
    const prev = state.prevNums[key];
    const changed = Number.isFinite(num) && prev !== undefined && Math.abs(num - prev) > 0.001;
    if (Number.isFinite(num)) state.prevNums[key] = num;
    return `<div class="card"><div class="kpi-lbl">${esc(l)}</div><div class="kpi-val ${changed ? 'num-bump' : ''}" data-kpi="${esc(key)}">${esc(v)}</div>${sub ? `<div class="kpi-sub">${esc(sub)}</div>` : ''}</div>`;
  }).join('');
};

const drawBatteryTwin3D = (bundle) => {
  if (!bundle) {
    return `<svg viewBox="0 0 320 155" style="width:100%;max-width:340px;height:145px">
      <polygon points="160,22 280,68 160,114 40,68" fill="rgba(0,212,255,0.06)" stroke="rgba(0,212,255,0.35)" stroke-dasharray="4 4"/>
      <text x="160" y="72" text-anchor="middle" fill="#94A3B8" font-size="11">Waiting for telemetry pack...</text>
    </svg>`;
  }
  const st = bundle.source_telemetry, bh = bundle.battery_health;
  const soc = Math.max(0, Math.min(100, Number(st.soc) || 0));
  const temp = Number(st.temperature) || 25;
  const accent = temp >= 58 ? '#EF4444' : (temp >= 45 ? '#F59E0B' : (st.charging_status ? '#00D4FF' : '#10B981'));
  const banks = 8;
  const filled = Math.round((soc / 100) * banks);
  let cellsSvg = '';
  for (let i = 0; i < banks; i++) {
    const x0 = 88 + i * 18;
    const isOn = i < filled;
    cellsSvg += `<rect x="${x0}" y="54" width="13" height="36" rx="3" fill="${isOn ? accent : 'rgba(34,48,68,0.65)'}" opacity="${isOn ? '0.92' : '0.45'}" stroke="${accent}" stroke-opacity="0.35"/>`;
  }
  const flowBadge = st.charging_status
    ? `<text x="160" y="138" text-anchor="middle" fill="#00D4FF" font-size="10.5" font-family="ui-monospace,monospace">&gt;&gt;&gt; CHARGING ACTIVE (${st.charging_power} kW) &gt;&gt;&gt;</text>`
    : `<text x="160" y="138" text-anchor="middle" fill="#94A3B8" font-size="10.5" font-family="ui-monospace,monospace">${esc(bundle.vehicle_id)} PACK TWIN &bull; ${esc(bh.condition_class.toUpperCase())}</text>`;
  return `<svg viewBox="0 0 320 150" style="width:100%;max-width:340px;height:142px">
    <defs>
      <radialGradient id="twinGlow" cx="50%" cy="50%" r="50%">
        <stop offset="0%" stop-color="${accent}" stop-opacity="0.28"/>
        <stop offset="100%" stop-color="${accent}" stop-opacity="0"/>
      </radialGradient>
    </defs>
    <ellipse cx="160" cy="78" rx="130" ry="52" fill="url(#twinGlow)"/>
    <polygon points="160,16 292,66 160,116 28,66" fill="rgba(12,19,30,0.85)" stroke="${accent}" stroke-width="1.4" stroke-opacity="0.72"/>
    <polygon points="28,66 160,116 160,126 28,76" fill="rgba(8,13,22,0.92)" stroke="${accent}" stroke-opacity="0.4"/>
    <polygon points="292,66 160,116 160,126 292,76" fill="rgba(16,26,40,0.92)" stroke="${accent}" stroke-opacity="0.4"/>
    <rect x="78" y="46" width="164" height="52" rx="7" fill="rgba(5,8,13,0.85)" stroke="${accent}" stroke-opacity="0.45"/>
    ${cellsSvg}
    <text x="160" y="37" text-anchor="middle" fill="#F8FAFC" font-size="11" font-weight="700">${esc(bundle.vehicle_id)} &bull; SOC ${soc.toFixed(1)}% &bull; ${temp.toFixed(1)}&deg;C</text>
    ${flowBadge}
  </svg>`;
};

const drawSvgChart = (el, seriesList, yUnit = '') => {
  if (!el) return;
  const flat = seriesList.flatMap(s => s.pts.map(p => p.y));
  if (!flat.length) {
    el.innerHTML = '<div class="empty-box" style="padding:54px">Waiting for live streamed points in selected window...</div>';
    return;
  }
  const id = el.id || 'chart';
  state.chartSeries[id] = { seriesList, yUnit };
  const w = 540, h = 185, padL = 44, padR = 14, padT = 14, padB = 24;
  let minY = Math.min(...flat), maxY = Math.max(...flat);
  if (Math.abs(maxY - minY) < 0.01) { minY -= 1; maxY += 1; }
  const colors = ['#00D4FF', '#F59E0B', '#10B981', '#EF4444', '#A855F7'];

  const gridLines = [0.25, 0.5, 0.75].map(frac => {
    const gy = padT + frac * (h - padT - padB);
    return `<line x1="${padL}" y1="${gy.toFixed(1)}" x2="${w - padR}" y2="${gy.toFixed(1)}" stroke="rgba(56,86,120,0.22)" stroke-dasharray="3 3"/>`;
  }).join('');

  const defs = seriesList.map((s, idx) => {
    const col = colors[idx % colors.length];
    return `<linearGradient id="cg-${id}-${idx}" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="${col}" stop-opacity="0.24"/><stop offset="100%" stop-color="${col}" stop-opacity="0"/></linearGradient>`;
  }).join('');

  const paths = seriesList.map((s, idx) => {
    if (!s.pts.length) return '';
    const col = colors[idx % colors.length];
    const ptsXY = s.pts.map((p, i) => {
      const x = padL + (i / Math.max(1, s.pts.length - 1)) * (w - padL - padR);
      const y = padT + (1 - (p.y - minY) / (maxY - minY)) * (h - padT - padB);
      return [x, y];
    });
    const coords = ptsXY.map(([x, y]) => `${x.toFixed(1)},${y.toFixed(1)}`).join(' ');
    const area = seriesList.length === 1 && ptsXY.length > 1
      ? `<polygon points="${ptsXY[0][0].toFixed(1)},${h - padB} ${coords} ${ptsXY[ptsXY.length - 1][0].toFixed(1)},${h - padB}" fill="url(#cg-${id}-${idx})"/>`
      : '';
    const last = ptsXY[ptsXY.length - 1];
    return `${area}<polyline fill="none" stroke="${col}" stroke-width="2.1" stroke-linejoin="round" points="${coords}" />
      <circle cx="${last[0].toFixed(1)}" cy="${last[1].toFixed(1)}" r="3.4" fill="${col}" stroke="#05080D" stroke-width="1.2"/>`;
  }).join('');

  const legend = seriesList.map((s, idx) => `<span style="color:${colors[idx % colors.length]};margin-right:10px;font-size:11px">&#9632; ${esc(s.name)}</span>`).join('');
  el.innerHTML = `<div style="padding:0 6px 2px">${legend}</div>
    <svg class="chart-svg" data-chart-id="${esc(id)}" viewBox="0 0 ${w} ${h}" style="width:100%;height:158px;display:block;cursor:crosshair">
      <defs>${defs}</defs>
      ${gridLines}
      <line x1="${padL}" y1="${padT}" x2="${padL}" y2="${h - padB}" stroke="#223044"/>
      <line x1="${padL}" y1="${h - padB}" x2="${w - padR}" y2="${h - padB}" stroke="#223044"/>
      <text x="4" y="${padT + 8}" fill="#94A3B8" font-size="10">${maxY.toFixed(1)}${yUnit}</text>
      <text x="4" y="${h - padB}" fill="#94A3B8" font-size="10">${minY.toFixed(1)}${yUnit}</text>
      ${paths}
    </svg><div class="chart-tooltip"></div>`;

  const svg = el.querySelector('.chart-svg');
  const tip = el.querySelector('.chart-tooltip');
  if (svg && tip) {
    svg.addEventListener('mousemove', (ev) => {
      const rect = svg.getBoundingClientRect();
      const relX = (ev.clientX - rect.left) / Math.max(1, rect.width);
      const frac = Math.max(0, Math.min(1, (relX * w - padL) / (w - padL - padR)));
      const lines = seriesList.filter(s => s.pts.length).map((s, idx) => {
        const i = Math.min(s.pts.length - 1, Math.round(frac * (s.pts.length - 1)));
        const col = colors[idx % colors.length];
        return `<span style="color:${col}">&#9632;</span> ${esc(s.name)}: <strong>${Number(s.pts[i].y).toFixed(2)}${yUnit}</strong>`;
      });
      if (!lines.length) return;
      tip.innerHTML = lines.join('<br/>');
      tip.style.display = 'block';
      tip.style.left = `${Math.min(el.clientWidth - 150, Math.max(8, ev.clientX - el.getBoundingClientRect().left + 12))}px`;
      tip.style.top = '18px';
    });
    svg.addEventListener('mouseleave', () => { tip.style.display = 'none'; });
  }
};

const drawGauge = (label, val, unit, color) => {
  const pct = Math.max(0, Math.min(100, Number(val) || 0));
  const arcLen = 172.8;
  const dash = (pct / 100) * arcLen;
  return `<div style="text-align:center"><svg viewBox="0 0 140 92" style="width:142px;height:92px">
    <path d="M 15 75 A 55 55 0 0 1 125 75" fill="none" stroke="rgba(56,86,120,0.38)" stroke-width="11" stroke-linecap="round"/>
    <path d="M 15 75 A 55 55 0 0 1 125 75" fill="none" stroke="${color}" stroke-width="11" stroke-linecap="round" stroke-dasharray="${dash.toFixed(1)} 200" style="transition:stroke-dasharray .45s cubic-bezier(0.22,1,0.36,1)"/>
    <text x="70" y="61" text-anchor="middle" fill="#F8FAFC" font-size="18" font-weight="800">${pct.toFixed(1)}${unit}</text>
    <text x="70" y="82" text-anchor="middle" fill="#94A3B8" font-size="10.5" letter-spacing="0.06em">${esc(label)}</text>
  </svg></div>`;
};

const matchesSearch = (obj) => {
  if (!state.search) return true;
  return JSON.stringify(obj).toLowerCase().includes(state.search.toLowerCase());
};

const filteredVehicleIds = (snap) => {
  const all = Object.keys((snap.intelligence && snap.intelligence.vehicles) || {}).sort();
  if (!state.search) return all;
  return all.filter(id => matchesSearch(snap.intelligence.vehicles[id]));
};

const activeVehicleBundle = (snap) => {
  const vehicles = (snap.intelligence && snap.intelligence.vehicles) || {};
  const ids = Object.keys(vehicles).sort();
  if (!ids.length) return null;
  if (state.vehicle !== 'ALL' && vehicles[state.vehicle]) return vehicles[state.vehicle];
  return vehicles[ids[0]];
};

const renderOverview = (snap) => {
  const intel = snap.intelligence || { summary: {}, vehicles: {}, active_alerts: [] };
  const s = intel.summary || {};
  const focus = activeVehicleBundle(snap);
  const simSt = snap.simulator_status || {};
  const simConn = snap.simulator_connection || {};
  const simBadge = !simConn.connected ? 'LINK PENDING' : (simSt.running ? (simSt.paused ? 'PAUSED' : 'ACTIVE') : 'STOPPED');

  q('ov-hero').innerHTML = `
    <div>
      <div style="display:flex;align-items:center;gap:8px;margin-bottom:6px">
        <span class="pill ok"><span class="status-dot"></span>CONDENSE REAL-TIME PIPELINE</span>
        <span class="pill cyan">5-VEHICLE FLEET INTELLIGENCE</span>
      </div>
      <div style="font-size:20px;font-weight:800;letter-spacing:-0.02em" class="shiny-text">Mission Control &amp; Battery Telemetry Command</div>
      <div style="font-size:12.5px;color:var(--muted);margin-top:4px">Streaming synthetic BMS telemetry over Condense Kafka with real-time validation, tapered charging optimization, and transparent anomaly triage.</div>
      <div class="pipeline-track">
        <span class="pipe-node">1. Simulator (${esc(simBadge)})</span><span class="pipe-arrow">&#9656;</span>
        <span class="pipe-node">2. Condense Kafka (${snap.valid_events ?? 0} valid)</span><span class="pipe-arrow">&#9656;</span>
        <span class="pipe-node">3. Validator (${snap.invalid_events ?? 0} DLQ)</span><span class="pipe-arrow">&#9656;</span>
        <span class="pipe-node">4. Risk &amp; AI Engine</span>
      </div>
      <div class="row-actions" style="margin-top:11px">
        <button class="btn primary" onclick="jumpToPage('settings')">Launch Guided Demo (10 Steps)</button>
        <button class="btn emerald" onclick="simCmd({cmd:'start'})">Start Stream</button>
        <button class="btn amber" onclick="simCmd({cmd:'trigger_scenario',scenario:'overheating',vehicle_id:'EV_002'})">Test Thermal Fault</button>
      </div>
    </div>
    <div style="display:flex;flex-direction:column;align-items:center;justify-content:center">${drawBatteryTwin3D(focus)}</div>`;

  const kpis = [
    ['Total Vehicles', s.total_vehicles ?? 0, 'Observed in fleet'],
    ['Active Vehicles', s.active_vehicles ?? 0, (snap.active_vehicles || []).join(', ') || 'Waiting'],
    ['Average SOC', `${s.average_soc ?? 0}%`, 'Measured pack SOC'],
    ['Average SOH', `${s.average_soh ?? 0}%`, 'Estimated SOH index'],
    ['Active Charging', s.active_charging_sessions ?? 0, 'Concurrent sessions'],
    ['Critical Alerts', s.critical_alerts_count ?? 0, 'Open safety faults'],
    ['Fleet Health Score', s.fleet_health_score ?? 0, 'SOH & risk adjusted'],
    ['Live Events', snap.total_received_events ?? 0, `V:${snap.valid_events||0} I:${snap.invalid_events||0} D:${snap.duplicate_events||0}`],
  ];
  renderKpiGrid('overview-kpis', kpis);
  q('ov-win').textContent = `${state.windowMin}m window`;

  const ids = filteredVehicleIds(snap);
  const hist = (intel.histories || {});
  const targetIds = state.vehicle === 'ALL' ? ids : ids.filter(x => x === state.vehicle);
  drawSvgChart(q('ov-chart-soc'), targetIds.map(id => ({ name: id, pts: (hist[id]||[]).map(p => ({ y: p.soc })) })), '%');

  const classes = { Excellent: 0, Good: 0, Fair: 0, Degraded: 0, Critical: 0 };
  Object.values(intel.vehicles || {}).forEach(v => { const c = v.battery_health?.condition_class || 'Fair'; classes[c] = (classes[c]||0) + 1; });
  q('ov-dist').innerHTML = Object.entries(classes).map(([k, n]) => `
    <div style="margin-bottom:7px"><div class="kv"><span class="k">${k}</span><span class="v">${n}</span></div>
    <div class="bar-track"><div class="bar-fill" style="width:${Object.keys(intel.vehicles||{}).length ? (n/Object.keys(intel.vehicles||{}).length)*100 : 0}%"></div></div></div>`).join('');

  const alerts = (intel.active_alerts || []).filter(matchesSearch).slice(0, 4);
  q('ov-alerts').innerHTML = alerts.length ? alerts.map(a => `<div class="kv" style="padding:5px 0;border-bottom:1px solid var(--border)"><span class="k"><strong style="color:${a.severity==='CRITICAL'?'var(--red)':'var(--amber)'}">${esc(a.severity)}</strong> ${esc(a.title)}</span><span class="v">x${a.occurrence_count}</span></div>`).join('') : '<div class="kpi-sub">No matching active alerts.</div>';

  q('ov-table').innerHTML = ids.length ? ids.map(id => {
    const v = intel.vehicles[id], st = v.source_telemetry, drv = v.derived, bh = v.battery_health;
    return `<tr><td><strong>${esc(id)}</strong></td><td>${esc(v.scenario || '—')}</td><td>${st.soc}%</td><td>${st.soh}% (${esc(bh.condition_class)})</td><td>${st.temperature}&deg;C</td><td>${st.voltage}V / ${st.current}A</td><td>${drv.estimated_remaining_range_km} km</td><td>${v.risk.total_risk_score}/100</td><td><button class="btn" onclick="selectVehicle('${esc(id)}','battery')">Inspect</button></td></tr>`;
  }).join('') : '<tr><td colspan="9" class="k">Waiting for Condense stream events (or clear search filter)...</td></tr>';
};

const renderFleet = (snap) => {
  const sim = snap.simulator_status;
  const conn = snap.simulator_connection || {};
  const pausedList = sim?.paused_vehicles || [];
  if (conn.connected && sim) {
    const stateLabel = sim.running ? (sim.paused ? 'PAUSED' : 'RUNNING') : 'STOPPED';
    q('sim-status-line').textContent = `${conn.status_text} (${conn.mode}, ${conn.latency_ms ?? 0} ms) | State: ${stateLabel} | Interval: ${sim.interval_ms ?? '—'} ms | Tick: ${sim.tick_count ?? 0} | Paused vehicles: ${pausedList.join(', ') || 'None'} | Last event: ${snap.last_event_timestamp || '—'}`;
  } else {
    q('sim-status-line').textContent = `${conn.status_text || 'SIMULATOR DISCONNECTED'} — ${conn.last_error || 'Control API not connected.'} (Kafka stream continues independently if simulator pod is running).`;
  }

  const intel = snap.intelligence || { vehicles: {} };
  const ids = filteredVehicleIds(snap);
  q('fleet-cards').innerHTML = ids.length ? ids.map(id => {
    const v = intel.vehicles[id], st = v.source_telemetry, drv = v.derived;
    const isPaused = pausedList.includes(id);
    const cls = state.vehicle === id ? 'card tilt-card selected' : 'card tilt-card';
    return `<div class="${cls}" style="cursor:pointer" onclick="selectVehicle('${esc(id)}','fleet')">
      <div class="card-h"><strong style="color:var(--cyan)">${esc(id)}</strong><span class="pill ${isPaused?'warn':(st.temperature>=50?'warn':(st.charging_status?'cyan':'ok'))}"><span class="status-dot"></span>${isPaused?'PAUSED':(st.charging_status?'CHARGING':'ACTIVE')}</span></div>
      <div style="margin-bottom:8px"><div class="bar-track"><div class="bar-fill" style="width:${Math.max(0,Math.min(100,st.soc))}%"></div></div></div>
      <div class="kv">
        <span class="k">SOC / SOH</span><span class="v">${st.soc}% / ${st.soh}%</span>
        <span class="k">Temperature</span><span class="v">${st.temperature} &deg;C</span>
        <span class="k">Voltage / Current</span><span class="v">${st.voltage} V / ${st.current} A</span>
        <span class="k">Est. Range</span><span class="v">${drv.estimated_remaining_range_km} km</span>
        <span class="k">Last Update</span><span class="v" style="font-size:11px">${esc(st.timestamp)}</span>
      </div></div>`;
  }).join('') : '<div class="empty-box">Waiting for live streamed EV telemetry...</div>';

  const cur = activeVehicleBundle(snap);
  if (cur) {
    const st = cur.source_telemetry, d = cur.derived;
    const isPaused = pausedList.includes(cur.vehicle_id);
    const toggleBtn = isPaused
      ? `<button class="btn emerald" onclick="simCmd({cmd:'resume_vehicle',vehicle_id:'${esc(cur.vehicle_id)}'})">Resume ${esc(cur.vehicle_id)}</button>`
      : `<button class="btn amber" onclick="simCmd({cmd:'pause_vehicle',vehicle_id:'${esc(cur.vehicle_id)}'})">Pause ${esc(cur.vehicle_id)}</button>`;
    q('fleet-detail').innerHTML = `<div class="card-h"><h2 class="card-title">Vehicle Detail: ${esc(cur.vehicle_id)} (${esc(cur.scenario)})</h2>
      <div class="row-actions">${toggleBtn}<button class="btn" onclick="simCmd({cmd:'reset_vehicle',vehicle_id:'${esc(cur.vehicle_id)}'})">Reset ${esc(cur.vehicle_id)}</button></div></div>
      <div class="two-col" style="margin-bottom:0">
        <div><h4 style="margin:0 0 8px;color:var(--cyan)">Measured Source Telemetry (Synthetic=${cur.synthetic})</h4>
          <div class="kv"><span class="k">Event ID</span><span class="v">${esc(st.event_id)}</span><span class="k">Speed</span><span class="v">${st.speed} km/h</span><span class="k">Charging Power</span><span class="v">${st.charging_power} kW</span><span class="k">Coordinates</span><span class="v">${st.latitude}, ${st.longitude}</span></div></div>
        <div><h4 style="margin:0 0 8px;color:var(--emerald)">Derived Real-Time Metrics (Calculated)</h4>
          <div class="kv"><span class="k">Battery Power</span><span class="v">${d.battery_power_kw} kW</span><span class="k">SOC Rate</span><span class="v">${d.soc_change_rate_pct_per_min ?? 'warming'} %/min</span><span class="k">Temp Trend</span><span class="v">${esc(d.temperature_direction)}</span><span class="k">Quality</span><span class="v">${esc(d.data_quality_status)}</span></div></div>
      </div>`;
  } else { q('fleet-detail').innerHTML = '<div class="empty-box">Select a vehicle once telemetry arrives.</div>'; }

  const vidF = q('ev-filter-vid').value, typeF = q('ev-filter-type').value;
  const merged = [
    ...(snap.recent_valid || []).map(e => ({ id: e.event_id, ts: e.timestamp, vid: e.vehicle_id, type: 'valid', soc: e.soc, temp: e.temperature, status: e.validation_status })),
    ...(snap.recent_invalid || []).map(e => ({ id: e.event_id || e.validated_at, ts: e.timestamp || e.validated_at, vid: e.vehicle_id || 'unknown', type: e.validation_status === 'duplicate' ? 'duplicate' : 'invalid', soc: e.raw_payload?.soc ?? '—', temp: e.raw_payload?.temperature ?? '—', status: e.validation_status || 'invalid' })),
  ].filter(r => (!vidF || r.vid === vidF) && (typeF === 'all' || r.type === typeF) && matchesSearch(r)).slice(0, 25);
  q('event-stream-body').innerHTML = merged.map(r => {
    const key = `${r.type}:${r.id}:${r.ts}`;
    const isNew = !state.seenEvents.has(key);
    if (isNew) {
      state.seenEvents.add(key);
      if (state.seenEvents.size > 400) state.seenEvents.clear();
    }
    return `<tr class="${isNew ? 'row-flash' : ''}"><td style="font-size:11px">${esc(r.ts)}</td><td>${esc(r.vid)}</td><td>${esc(r.type)}</td><td>${esc(r.soc)}</td><td>${esc(r.temp)}</td><td><span class="pill ${r.type==='valid'?'ok':(r.type==='duplicate'?'warn':'bad')}">${esc(r.status)}</span></td></tr>`;
  }).join('') || '<tr><td colspan="6" class="k">No matching stream events.</td></tr>';
};

const renderBattery = (snap) => {
  const cur = activeVehicleBundle(snap);
  if (!cur) { q('battery-top').innerHTML = '<div class="empty-box">Waiting for live battery telemetry...</div>'; return; }
  const st = cur.source_telemetry, bh = cur.battery_health, drv = cur.derived, hs = snap.intelligence.histories?.[cur.vehicle_id] || [];
  q('battery-top').innerHTML = `
    <div class="card">
      <div class="card-h"><h2 class="card-title">${esc(cur.vehicle_id)} Battery Gauges &amp; Pack Twin</h2><span class="pill ${bh.condition_class==='Critical'?'bad':'ok'}">${esc(bh.condition_class)} (Estimated Model)</span></div>
      <div style="display:flex;justify-content:space-around;flex-wrap:wrap;gap:12px">${drawGauge('SOC', st.soc, '%', '#00D4FF')}${drawGauge('SOH', st.soh, '%', '#10B981')}${drawGauge('RISK', cur.risk.total_risk_score, '', '#F59E0B')}</div>
      <div style="display:flex;justify-content:center;margin-top:6px">${drawBatteryTwin3D(cur)}</div>
      <div class="kpi-sub" style="white-space:normal;margin-top:6px">${esc(bh.model_note)}</div>
    </div>
    <div class="card">
      <div class="card-h"><h2 class="card-title">Capacity, Range &amp; Degradation Factors</h2><span class="pill cyan">Rule + Model Estimate</span></div>
      <div class="kv">
        <span class="k">Est. Remaining Range</span><span class="v">${drv.estimated_remaining_range_km} km</span>
        <span class="k">Usable / Rated Capacity</span><span class="v">${bh.estimated_usable_capacity_kwh} / ${bh.rated_capacity_kwh} kWh</span>
        <span class="k">SOH Uncertainty Band</span><span class="v">&plusmn;${bh.soh_uncertainty_pct}%</span>
        <span class="k">Cycle Count</span><span class="v">${bh.cycle_count}</span>
        <span class="k">Est. Degradation Rate</span><span class="v">${bh.degradation_rate_pct_per_100_cycles}% / 100 cyc</span>
        <span class="k">Thermal Stress Level</span><span class="v">${esc(bh.thermal_stress_level)}</span>
        <span class="k">Charging Behavior</span><span class="v">${st.charging_status ? `Charging (${st.charging_power} kW)` : 'Discharging / Driving'}</span>
      </div>
    </div>`;
  drawSvgChart(q('bat-chart-temp'), [{ name: `${cur.vehicle_id} Temp`, pts: hs.map(p => ({ y: p.temperature })) }], 'C');
  drawSvgChart(q('bat-chart-volt'), [{ name: `${cur.vehicle_id} Voltage`, pts: hs.map(p => ({ y: p.voltage })) }], 'V');

  const cells = cur.cell_monitoring;
  if (cells.available) {
    q('battery-cells').innerHTML = `<div class="card-h"><h2 class="card-title">Synthetic Cell Voltage Monitor</h2><span class="pill ${cells.imbalance_status==='balanced'?'ok':'warn'}">Spread: ${cells.spread_mv} mV</span></div>
      <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:8px">${cells.cell_voltages.map((cv, i) => `<div class="card" style="padding:8px;text-align:center"><div class="k" style="font-size:11px">Cell ${i+1}</div><div style="font-weight:700;color:${cells.abnormal_cell_indices.includes(i)?'var(--red)':'var(--cyan)'}">${cv}V</div></div>`).join('')}</div>`;
  } else {
    q('battery-cells').innerHTML = `<div class="card-h"><h2 class="card-title">Cell Voltage Monitor</h2><span class="pill warn">UNAVAILABLE</span></div><div class="kpi-sub" style="white-space:normal">${esc(cells.note)}</div>`;
  }
  const rul = bh.rul;
  q('battery-rul').innerHTML = `<div class="card-h"><h2 class="card-title">Remaining Useful Life (Simulated Estimate)</h2><span class="pill cyan">Conf: ${esc(rul.confidence)}</span></div>
    <div class="kv"><span class="k">Target SOH Threshold</span><span class="v">${rul.threshold_soh_pct}%</span><span class="k">Est. Remaining Cycles</span><span class="v">${rul.estimated_remaining_cycles}</span><span class="k">Est. Remaining Months</span><span class="v">${rul.estimated_remaining_months}</span></div>
    <ul style="margin:10px 0 0 18px;font-size:12px;color:var(--muted)">${rul.contributing_factors.map(f => `<li>${esc(f)}</li>`).join('')}</ul>`;
};

const renderCharging = (snap) => {
  const intel = snap.intelligence || {};
  const ctrl = intel.user_controls || {};
  const tariff = ctrl.tariff || {};
  const cur = activeVehicleBundle(snap);
  const ctrlCard = q('charging-controls-card');
  const editingCharging = ctrlCard && document.activeElement && ctrlCard.contains(document.activeElement) && document.activeElement.tagName === 'INPUT';
  if (!editingCharging) {
    ctrlCard.innerHTML = `<div class="card-h"><h2 class="card-title">Configurable Tariff &amp; Target Controls</h2><span class="pill cyan">Synthetic Utility</span></div>
      <div class="kv" style="gap:8px">
        <span class="k">Target SOC (%)</span><input id="c-target-soc" type="number" min="20" max="100" value="${ctrl.target_soc ?? 85}" />
        <span class="k">Max Budget (${esc(tariff.currency||'USD')})</span><input id="c-budget" type="number" min="1" max="500" step="0.5" value="${ctrl.max_budget ?? 15}" />
        <span class="k">Departure Hour (0-23 UTC)</span><input id="c-dep-hr" type="number" min="0" max="23" step="1" value="${ctrl.departure_hour ?? 7}" />
        <span class="k">Off-Peak Rate</span><input id="c-offpeak" type="number" step="0.01" value="${tariff.off_peak_rate ?? 0.11}" />
        <span class="k">Standard Rate</span><input id="c-std" type="number" step="0.01" value="${tariff.standard_rate ?? 0.18}" />
        <span class="k">Peak Rate</span><input id="c-peak" type="number" step="0.01" value="${tariff.peak_rate ?? 0.32}" />
      </div>
      <div style="margin-top:10px"><button class="btn primary" onclick="saveChargingConfig()">Apply Charging Config</button></div>`;
  }

  if (cur) {
    const rec = cur.charging_recommendation;
    q('charging-rec-card').innerHTML = `<div class="card-h"><h2 class="card-title">Smart Recommendation: ${esc(cur.vehicle_id)}</h2><span class="pill ${rec.safe_to_charge?'ok':'bad'}">${esc(rec.action)}</span></div>
      <div class="kv">
        <span class="k">Optimal Window</span><span class="v">${esc(rec.optimal_window)}</span>
        <span class="k">Power / Est. Duration</span><span class="v">${rec.recommended_power_kw} kW / ${rec.estimated_duration_min} min</span>
        <span class="k">Off-Peak / Std / Peak Cost</span><span class="v">${esc(rec.currency)} ${rec.estimated_cost_off_peak} / ${rec.estimated_cost_standard ?? '—'} / ${rec.estimated_cost_peak}</span>
        <span class="k">Potential Savings / Monthly</span><span class="v" style="color:var(--emerald)">${esc(rec.currency)} ${rec.potential_savings} / ${rec.monthly_estimate}</span>
      </div>
      <ul style="margin:8px 0 0 18px;font-size:12px;color:var(--muted)">${rec.explanations.map(e => `<li>${esc(e)}</li>`).join('')}</ul>`;
  } else {
    q('charging-rec-card').innerHTML = '<div class="empty-box">Waiting for live vehicle telemetry...</div>';
  }

  const sessions = Object.values(intel.vehicles || {}).map(v => v.charging_session);
  q('charging-sessions-card').innerHTML = `<div class="card-h"><h2 class="card-title">Concurrent Charging Sessions</h2></div>
    <table><thead><tr><th>Vehicle</th><th>Status</th><th>SOC</th><th>Power</th><th>Energy</th><th>Duration</th></tr></thead>
    <tbody>${sessions.map(s => `<tr><td>${esc(s.vehicle_id)}</td><td>${esc(s.status)}</td><td>${s.current_soc}% -> ${s.target_soc}%</td><td>${s.charging_power_kw} kW</td><td>${s.energy_delivered_kwh} kWh</td><td>${s.duration_sec}s</td></tr>`).join('') || '<tr><td colspan="6">None</td></tr>'}</tbody></table>`;
  if (cur) drawSvgChart(q('chg-chart-energy'), [{ name: `${cur.vehicle_id} Energy`, pts: (intel.histories?.[cur.vehicle_id]||[]).map(p => ({ y: p.energy_consumption })) }], '');
};

const renderMaintenance = (snap) => {
  const intel = snap.intelligence || {};
  const queue = (intel.maintenance_queue || []).filter(matchesSearch);
  q('maint-risk-card').innerHTML = `<div class="card-h"><h2 class="card-title">Fleet Heuristic Risk Ranking</h2><span class="pill warn">0-100 Index (Heuristic)</span></div>
    <table><thead><tr><th>Vehicle</th><th>Risk</th><th>Urgency</th><th>Recommended Action</th></tr></thead>
    <tbody>${queue.map(m => `<tr><td><strong>${esc(m.vehicle_id)}</strong></td><td>${m.risk_score}</td><td><span class="pill ${m.urgency==='CRITICAL'?'bad':(m.urgency==='HIGH'?'warn':'ok')}">${esc(m.urgency)}</span></td><td>${esc(m.recommended_service)}</td></tr>`).join('') || '<tr><td colspan="4">Waiting...</td></tr>'}</tbody></table>`;

  const dist = intel.fault_distribution || {};
  q('maint-faults-card').innerHTML = `<div class="card-h"><h2 class="card-title">Fault Category Distribution</h2></div>
    ${Object.entries(dist).map(([c, n]) => `<div class="kv" style="padding:5px 0;border-bottom:1px solid var(--border)"><span class="k">${esc(c)}</span><span class="v">${n}</span></div>`).join('') || '<div class="kpi-sub">Zero faults classified yet.</div>'}`;

  const alerts = (intel.active_alerts || []).filter(matchesSearch);
  q('maint-alerts-card').innerHTML = `<div class="card-h"><h2 class="card-title">Active Alerts (${alerts.length})</h2></div>
    ${alerts.map(a => `<div class="card" style="margin-bottom:8px;padding:10px"><div class="card-h"><strong>${esc(a.title)}</strong><div class="row-actions">${a.recurring_fault?'<span class="pill warn">RECURRING</span>':''}<span class="pill ${a.severity==='CRITICAL'?'bad':'warn'}">${esc(a.severity)} x${a.occurrence_count}</span></div></div>
      <div class="kpi-sub" style="white-space:normal">${esc(a.message)}</div>
      <div class="row-actions" style="margin-top:8px"><button class="btn" onclick="alertAction('${esc(a.alert_id)}','acknowledge')" ${a.acknowledged?'disabled':''}>${a.acknowledged?'Acked':'Acknowledge'}</button><button class="btn emerald" onclick="alertAction('${esc(a.alert_id)}','resolve')">Resolve</button></div></div>`).join('') || '<div class="kpi-sub">All clear — no open alerts matching filter.</div>'}`;

  const hist = (intel.alert_history || []).slice(0, 14);
  q('maint-history-card').innerHTML = `<div class="card-h"><h2 class="card-title">Resolved Alerts &amp; Maintenance Log</h2></div>
    ${hist.map(h => `<div class="kpi-sub" style="padding:4px 0;border-bottom:1px solid var(--border)">[${esc(h.resolved_at || h.created_at)}] ${esc(h.vehicle_id)}: Resolved ${esc(h.title)} (x${h.occurrence_count || 1})</div>`).join('') || '<div class="kpi-sub">No resolved alerts logged yet.</div>'}`;
};

const renderAnalytics = (snap) => {
  const simConn = snap.simulator_connection || {};
  renderKpiGrid('analytics-kpis', [
    ['Stream State', (snap.connection_status||'').toUpperCase(), 'Condense Kafka transport'],
    ['Simulator Link', simConn.connected ? (simConn.mode||'OK').toUpperCase() : 'DISCONNECTED', simConn.url || 'Status check'],
    ['Reconnect Count', snap.reconnect_count ?? 0, 'Automatic backoff recovery'],
    ['Valid Routed', snap.valid_events ?? 0, 'Processed telemetry'],
    ['Invalid / Dupes', `${snap.invalid_events ?? 0} / ${snap.duplicate_events ?? 0}`, 'DLQ invalid & deduplicated'],
  ]);
  const hist = (snap.intelligence?.histories || {});
  const ids = state.vehicle === 'ALL' ? Object.keys(hist).sort() : [state.vehicle].filter(x => hist[x]);
  drawSvgChart(q('ana-soc'), ids.map(id => ({ name: id, pts: hist[id].map(p => ({ y: p.soc })) })), '%');
  drawSvgChart(q('ana-curr'), ids.map(id => ({ name: id, pts: hist[id].map(p => ({ y: p.current })) })), 'A');
  drawSvgChart(q('ana-volt'), ids.map(id => ({ name: id, pts: hist[id].map(p => ({ y: p.voltage })) })), 'V');
  drawSvgChart(q('ana-eng'), ids.map(id => ({ name: id, pts: hist[id].map(p => ({ y: p.energy_consumption })) })), '');
};

const renderSettingsAndDemo = (snap) => {
  const stepInfo = DEMO_STEPS[state.demoStep % DEMO_STEPS.length];
  q('demo-card').innerHTML = `<div class="card-h"><h2 class="card-title">Phase 9 Guided Demonstration Mode</h2><span class="pill cyan">Step ${(state.demoStep % DEMO_STEPS.length)+1}/10</span></div>
    <p style="font-size:13px;color:var(--muted)">Next sequence step: <strong style="color:var(--text)">${esc(stepInfo.title)}</strong></p>
    <div class="bar-track" style="margin-bottom:10px"><div class="bar-fill" style="width:${((state.demoStep % DEMO_STEPS.length) + 1) * 10}%"></div></div>
    <div class="row-actions"><button class="btn primary" onclick="runDemoStep()">Execute Next Demo Step</button><button class="btn amber" onclick="resetDemo()">Reset Demo Fleet</button></div>
    <ol style="font-size:12px;color:var(--muted);margin-top:12px">${DEMO_STEPS.map((s,i)=>`<li style="color:${i===state.demoStep?'var(--cyan)':'var(--muted)'};font-weight:${i===state.demoStep?'700':'400'}">${esc(s.title)}</li>`).join('')}</ol>`;

  const cfg = snap.config_summary || {}, ctrl = snap.intelligence?.user_controls || {}, sim = snap.simulator_status || {};
  const scard = q('settings-card');
  const editingSettings = scard && document.activeElement && scard.contains(document.activeElement) && document.activeElement.tagName === 'INPUT';
  if (!editingSettings) {
    scard.innerHTML = `<div class="card-h"><h2 class="card-title">Fault Thresholds, Frequency &amp; Scenarios</h2></div>
      <div class="kv" style="gap:8px;margin-bottom:10px">
        <span class="k">Temp Warning (&deg;C)</span><input id="s-twarn" type="number" value="${ctrl.temp_warning_c ?? 45}" />
        <span class="k">Temp Critical (&deg;C)</span><input id="s-tcrit" type="number" value="${ctrl.temp_critical_c ?? 58}" />
        <span class="k">SOH RUL Threshold (%)</span><input id="s-soh" type="number" value="${ctrl.soh_threshold_pct ?? 70}" />
        <span class="k">Auto-Inject Invalid Every N</span><input id="s-inv-n" type="number" min="0" value="${sim.inject_invalid_every_n ?? 0}" />
      </div>
      <div class="row-actions" style="margin-bottom:8px"><button class="btn primary" onclick="saveThresholds()">Save Thresholds &amp; Sim Config</button>
        <button class="btn" onclick="simCmd({cmd:'set_frequency',interval_ms:1000})">1s Freq</button>
        <button class="btn" onclick="simCmd({cmd:'set_frequency',interval_ms:2000})">2s Freq</button>
        <button class="btn" onclick="simCmd({cmd:'set_frequency',interval_ms:5000})">5s Freq</button>
      </div>
      <div class="row-actions">
        <button class="btn amber" onclick="simCmd({cmd:'trigger_scenario',scenario:'overheating',vehicle_id:'EV_002'})">Overheating</button>
        <button class="btn amber" onclick="simCmd({cmd:'trigger_scenario',scenario:'voltage_drop',vehicle_id:'EV_004'})">Voltage Drop</button>
        <button class="btn amber" onclick="simCmd({cmd:'trigger_scenario',scenario:'excessive_current',vehicle_id:'EV_002'})">Excessive Current</button>
        <button class="btn amber" onclick="simCmd({cmd:'trigger_scenario',scenario:'cell_imbalance',vehicle_id:'EV_004'})">Cell Imbalance</button>
        <button class="btn red" onclick="simCmd({cmd:'inject_invalid',case:'bad_temperature'})">Sensor Failure (Invalid)</button>
      </div>`;
  }

  q('security-card').innerHTML = `<div class="card-h"><h2 class="card-title">Condense Kafka &amp; Service Control Status (Credentials Redacted)</h2><span class="pill ok">No Secrets in Browser</span></div>
    <pre>${esc(JSON.stringify({ simulator_connection: snap.simulator_connection, config_summary: cfg }, null, 2))}</pre>`;
};

const renderTopStatus = (snap) => {
  const conn = q('top-conn'), st = (snap.connection_status || 'unknown').toUpperCase();
  conn.innerHTML = `<span class="status-dot"></span>STREAM: ${esc(st)}`;
  conn.className = `pill ${snap.connection_status==='connected'?'ok':(snap.connection_status==='reconnecting'?'warn':'bad')}`;

  const simConn = snap.simulator_connection || {};
  const simPill = q('top-sim');
  if (simConn.connected) {
    simPill.innerHTML = `<span class="status-dot"></span>SIM: ${simConn.mode === 'in_process' ? 'LOCAL OK' : 'REMOTE OK'}`;
    simPill.className = 'pill ok';
  } else {
    simPill.innerHTML = `<span class="status-dot"></span>SIM: ${simConn.mode === 'unconfigured_remote' ? 'UNCONFIGURED' : 'UNREACHABLE'}`;
    simPill.className = `pill ${simConn.mode === 'unconfigured_remote' ? 'warn' : 'bad'}`;
  }

  const ssePill = q('top-sse');
  ssePill.innerHTML = `<span class="status-dot"></span>SSE: ${state.sseState.toUpperCase()}`;
  ssePill.className = `pill ${state.sseState === 'live' ? 'ok' : 'warn'}`;

  const banner = q('conn-banner'), bText = q('conn-banner-text');
  if (state.fetchError) {
    banner.className = 'conn-banner error';
    bText.textContent = `Dashboard connection error: ${state.fetchError}`;
  } else if (snap.connection_status === 'disconnected' || snap.connection_status === 'reconnecting') {
    banner.className = 'conn-banner';
    bText.textContent = `Kafka stream ${snap.connection_status}: ${snap.last_error || 'awaiting broker recovery...'}`;
  } else {
    banner.className = 'conn-banner hidden';
  }
};

const renderAll = () => {
  const snap = state.snap;
  if (!snap) return;
  const tot = Number(snap.total_received_events || 0);
  if (tot > state.lastTotalEvents && state.lastTotalEvents > 0) {
    triggerBgPulse('#10b981', 0.65, 0.25);
  }
  state.lastTotalEvents = tot;

  renderTopStatus(snap);

  const alerts = snap.intelligence?.active_alerts || [];
  q('notif-count').textContent = String(alerts.length);
  const badge = q('nav-alert-badge');
  if (badge) {
    badge.textContent = String(alerts.length);
    badge.classList.toggle('show', alerts.length > 0);
  }
  if (alerts.length > state.lastAlertCount) {
    const nb = q('notif-btn');
    nb.classList.remove('bell-shake');
    void nb.offsetWidth;
    nb.classList.add('bell-shake');
    triggerBgPulse('#ef4444', 0.85, 0.2);
  }
  state.lastAlertCount = alerts.length;

  q('notif-list').innerHTML = alerts.map(a => `<div class="card" style="margin-bottom:8px;padding:9px"><div class="card-h"><strong>${esc(a.title)}</strong><span class="pill ${a.severity==='CRITICAL'?'bad':'warn'}">${esc(a.severity)}</span></div><div class="kpi-sub" style="white-space:normal">${esc(a.message)}</div></div>`).join('') || '<div class="kpi-sub">No active alerts.</div>';

  const vids = Object.keys(snap.intelligence?.vehicles || {}).sort();
  const sel = q('global-vehicle'), evSel = q('ev-filter-vid');
  if (sel.options.length !== vids.length + 1) {
    sel.innerHTML = `<option value="ALL">All Vehicles (${vids.length})</option>` + vids.map(v => `<option value="${esc(v)}">${esc(v)}</option>`).join('');
    evSel.innerHTML = `<option value="">All Vehicles</option>` + vids.map(v => `<option value="${esc(v)}">${esc(v)}</option>`).join('');
    sel.value = vids.includes(state.vehicle) ? state.vehicle : 'ALL';
  }

  q('sim-controls-row').innerHTML = `
    <button class="btn emerald" onclick="simCmd({cmd:'start'})">Start</button>
    <button class="btn amber" onclick="simCmd({cmd:'pause'})">Pause</button>
    <button class="btn cyan" onclick="simCmd({cmd:'resume'})">Resume</button>
    <button class="btn red" onclick="simCmd({cmd:'stop'})">Stop</button>
    <button class="btn" onclick="simCmd({cmd:'reset_all'})">Reset All</button>
    <button class="btn primary" onclick="simCmd({cmd:'trigger_scenario',scenario:'overheating',vehicle_id:'EV_002'})">Spike EV_002 Temp</button>
    <button class="btn" onclick="simCmd({cmd:'inject_invalid',case:'soc_out_of_range'})">Inject Invalid Event</button>`;

  if (state.page === 'overview') renderOverview(snap);
  else if (state.page === 'fleet') renderFleet(snap);
  else if (state.page === 'battery') renderBattery(snap);
  else if (state.page === 'charging') renderCharging(snap);
  else if (state.page === 'maintenance') renderMaintenance(snap);
  else if (state.page === 'analytics') renderAnalytics(snap);
  else if (state.page === 'settings') renderSettingsAndDemo(snap);
};

window.jumpToPage = (page) => switchPage(page);
window.setWindowPreset = (min) => {
  state.windowMin = Number(min);
  q('window-filter').value = String(min);
  document.querySelectorAll('#window-seg .seg-btn').forEach(b => b.classList.toggle('active', Number(b.dataset.win) === Number(min)));
  showToast('Window updated', `Showing last ${min} minute(s)`, 'cyan');
  connectSse();
  refreshSnap();
};
window.toggleFx = () => {
  state.fxEnabled = !state.fxEnabled;
  document.body.classList.toggle('fx-off', !state.fxEnabled);
  q('fx-toggle').textContent = state.fxEnabled ? 'FX: ON' : 'FX: OFF';
  showToast('Visual Effects', state.fxEnabled ? 'Ambient grid & 3D tilt enabled' : 'Reduced motion mode active', 'cyan');
};
window.selectVehicle = (vid, page) => { state.vehicle = vid; q('global-vehicle').value = vid; if (page) switchPage(page); else renderAll(); };
window.simCmd = async (payload) => {
  try {
    const res = await postJson('/api/simulator/control', payload);
    if (!res.httpOk || !res.ok) {
      const msg = res.error || `HTTP ${res.httpStatus}`;
      showToast('Simulator Control Failed', msg, 'bad');
      await refreshSnap();
      return false;
    }
    const modeNote = res.remote ? 'remote pod confirmed' : 'local simulator confirmed';
    showToast(`Simulator: ${payload.cmd}`, `${payload.scenario || payload.case || payload.vehicle_id || 'fleet'} (${modeNote})`, payload.scenario ? 'warn' : 'ok');
    triggerBgPulse(payload.scenario ? '#f59e0b' : '#10b981', 0.3, 0.3);
    await refreshSnap();
    return true;
  } catch (err) {
    showToast('Simulator Control Error', err?.message || 'Network request failed', 'bad');
    return false;
  }
};
window.applySelectedScenario = async () => {
  const vid = q('ctrl-target-vid')?.value || 'EV_002';
  const scenario = q('ctrl-scenario')?.value || 'overheating';
  await window.simCmd({ cmd: 'trigger_scenario', scenario, vehicle_id: vid });
};
window.alertAction = async (alert_id, action) => {
  try {
    const res = await postJson('/api/alerts/action', { alert_id, action });
    if (!res.httpOk || !res.ok) {
      showToast('Alert Update Failed', res.error || `Alert ${alert_id} not updated`, 'bad');
      return;
    }
    showToast(`Alert ${action}d`, alert_id, action === 'resolve' ? 'ok' : 'cyan');
    await refreshSnap();
  } catch (err) {
    showToast('Alert Action Failed', err?.message || 'Request failed', 'bad');
  }
};
window.saveChargingConfig = async () => {
  try {
    const payload = {
      target_soc: Number(q('c-target-soc').value),
      max_budget: Number(q('c-budget').value),
      departure_hour: Number(q('c-dep-hr').value),
      tariff: {
        off_peak_rate: Number(q('c-offpeak').value),
        standard_rate: Number(q('c-std').value),
        peak_rate: Number(q('c-peak').value),
      }
    };
    const res = await postJson('/api/charging/config', payload);
    if (!res.httpOk || !res.ok) {
      showToast('Config Rejected', res.error || 'Failed updating charging engine', 'bad');
      return;
    }
    showToast('Charging settings applied', `Target ${payload.target_soc}% before ${String(payload.departure_hour).padStart(2,'0')}:00`, 'ok');
    await refreshSnap();
  } catch (err) {
    showToast('Config Save Error', err?.message || 'Network failure', 'bad');
  }
};
window.saveThresholds = async () => {
  try {
    const res = await postJson('/api/charging/config', {
      temp_warning_c: Number(q('s-twarn').value),
      temp_critical_c: Number(q('s-tcrit').value),
      soh_threshold_pct: Number(q('s-soh').value),
    });
    if (!res.httpOk || !res.ok) {
      showToast('Thresholds Rejected', res.error || 'Update failed', 'bad');
      return;
    }
    const invN = Number(q('s-inv-n')?.value ?? 0);
    await postJson('/api/simulator/control', { cmd: 'configure', inject_invalid_every_n: invN });
    showToast('Fault thresholds saved', `Warn ${q('s-twarn').value}°C / Crit ${q('s-tcrit').value}°C`, 'ok');
    await refreshSnap();
  } catch (err) {
    showToast('Save Thresholds Error', err?.message || 'Network failure', 'bad');
  }
};
window.askAssistant = async (text) => {
  const question = text || q('ai-input').value.trim();
  if (!question) return;
  q('ai-input').value = '';
  const log = q('chat-log');
  log.innerHTML += `<div class="msg user"><strong>You:</strong> ${esc(question)}</div>`;
  q('ai-thinking').style.display = 'flex';
  try {
    const data = await postJson('/api/assistant/ask', { question, vehicle_id: state.vehicle === 'ALL' ? null : state.vehicle });
    if (!data.httpOk) {
      log.innerHTML += `<div class="msg"><strong>Error:</strong> ${esc(data.error || 'Assistant request failed')}</div>`;
      return;
    }
    log.innerHTML += `<div class="msg"><strong>EVision AI:</strong> ${esc(data.answer)}</div>`;
    log.scrollTop = log.scrollHeight;
    const llmMode = data.provenance?.explanation_mode || 'deterministic_rule_engine';
    q('ai-mode').textContent = data.provenance?.llm_status?.fallback_reason ? `${llmMode} (fallback)` : llmMode;
    q('ai-provenance').textContent = JSON.stringify({ structured_recommendation: data.structured_recommendation, provenance: data.provenance }, null, 2);
  } catch (err) {
    log.innerHTML += `<div class="msg"><strong>Error:</strong> ${esc(err?.message || 'Assistant network error')}</div>`;
  } finally {
    q('ai-thinking').style.display = 'none';
  }
};
window.copyProvenance = async () => {
  try {
    await navigator.clipboard.writeText(q('ai-provenance').textContent || '');
    showToast('Provenance JSON copied', 'Ready for inspection', 'ok');
  } catch {
    showToast('Clipboard blocked', 'Select JSON text manually', 'warn');
  }
};
window.runDemoStep = async () => {
  const s = DEMO_STEPS[state.demoStep % DEMO_STEPS.length];
  if (s.action) {
    const ok = await window.simCmd(s.action);
    if (!ok) {
      showToast('Demo Step Simulator Unreachable', 'Check remote simulator link before running simulator actions.', 'bad');
      return;
    }
  }
  if (s.focusVehicle) { state.vehicle = s.focusVehicle; q('global-vehicle').value = s.focusVehicle; }
  switchPage(s.page);
  if (s.ask) await window.askAssistant(s.ask);
  showToast('Demo Step Executed', s.title, 'cyan');
  state.demoStep = (state.demoStep + 1) % DEMO_STEPS.length;
  await refreshSnap();
};
window.resetDemo = async () => {
  state.demoStep = 0; state.vehicle = 'ALL';
  if (await window.simCmd({ cmd: 'reset_all' })) {
    showToast('Demo fleet reset', 'All 5 vehicles restored to baseline', 'ok');
  }
};
window.retryConnection = () => {
  connectSse();
  refreshSnap();
};

const refreshSnap = async () => {
  try {
    const r = await fetch(`/api/snapshot?window=${state.windowMin}`);
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    state.snap = await r.json();
    state.fetchError = null;
    renderAll();
  } catch (err) {
    state.fetchError = err?.message || 'Unable to fetch /api/snapshot';
    const banner = q('conn-banner'), bText = q('conn-banner-text');
    if (banner && bText) {
      banner.className = 'conn-banner error';
      bText.textContent = `Dashboard connection error: ${state.fetchError}`;
    }
  }
};

const connectSse = () => {
  if (state.es) {
    try { state.es.close(); } catch {}
    state.es = null;
  }
  state.sseState = 'connecting';
  const es = new EventSource(`/api/stream?window=${state.windowMin}`);
  state.es = es;
  es.onopen = () => {
    state.sseState = 'live';
    state.sseDelayMs = 1000;
    state.fetchError = null;
    if (state.snap) renderTopStatus(state.snap);
  };
  es.onmessage = (ev) => {
    try {
      state.snap = JSON.parse(ev.data);
      state.sseState = 'live';
      state.fetchError = null;
      renderAll();
    } catch {}
  };
  es.onerror = () => {
    state.sseState = 'reconnecting';
    if (state.snap) renderTopStatus(state.snap);
    try { es.close(); } catch {}
    state.es = null;
    const waitMs = state.sseDelayMs;
    state.sseDelayMs = Math.min(8000, state.sseDelayMs * 2);
    setTimeout(connectSse, waitMs);
  };
};

document.querySelectorAll('.nav-btn').forEach(b => b.addEventListener('click', () => switchPage(b.dataset.page)));
q('toggle-side').addEventListener('click', () => q('sidebar').classList.toggle('collapsed'));
q('settings-shortcut').addEventListener('click', () => switchPage('settings'));
q('notif-btn').addEventListener('click', () => q('notif-drawer').classList.toggle('open'));
q('close-notif').addEventListener('click', () => q('notif-drawer').classList.remove('open'));
q('global-vehicle').addEventListener('change', (e) => { state.vehicle = e.target.value; renderAll(); });
q('global-search').addEventListener('input', (e) => { state.search = e.target.value.trim(); renderAll(); });
q('window-filter').addEventListener('change', (e) => { window.setWindowPreset(e.target.value); });
q('ev-filter-vid').addEventListener('change', renderAll);
q('ev-filter-type').addEventListener('change', renderAll);
q('ai-send').addEventListener('click', () => window.askAssistant());
q('ai-input').addEventListener('keydown', (e) => { if (e.key === 'Enter') window.askAssistant(); });
q('ai-suggestions').innerHTML = SUGGESTED.map(s => `<button class="btn" onclick="askAssistant(${JSON.stringify(s).replace(/"/g,'&quot;')})">${esc(s)}</button>`).join('');

initAmbientCanvas();
initInteractiveSurfaces();
refreshSnap();
connectSse();
setInterval(() => { if (state.sseState !== 'live') refreshSnap(); }, 2500);
</script>
</body>
</html>
"""


def build_dashboard_html() -> str:
    """Assemble full self-contained industrial EVision AI HTML UI."""
    return _HTML_BODY.replace("__CSS__", _CSS)
