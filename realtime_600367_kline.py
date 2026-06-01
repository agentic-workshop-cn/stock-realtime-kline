#!/usr/bin/env python
"""Real-time quote and 1-minute K-line demo using tdxpy.

Run once:
    python realtime_600367_kline.py --once

Run web UI:
    python realtime_600367_kline.py
"""

from __future__ import annotations

import argparse
import json
import math
import threading
import time
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

try:
    from tdxpy.hq import TdxHq_API
except ImportError as exc:  # pragma: no cover - environment guard
    raise SystemExit("缺少 tdxpy，请先安装 mootdx 或 tdxpy：pip install mootdx") from exc


# 改这里即可切换默认股票代码；也可以启动时用 --symbol 临时覆盖。
STOCK_SYMBOL = "600367"
DEFAULT_BAR_COUNT = 120
DEFAULT_REFRESH_SECONDS = 3
DEFAULT_KLINE_PERIOD = "day"
KLINE_PERIODS: dict[str, dict[str, Any]] = {
    "intraday": {"category": 8, "label": "日内"},
    "day": {"category": 9, "label": "日"},
    "week": {"category": 5, "label": "周"},
    "month": {"category": 6, "label": "月"},
}

DEFAULT_SERVERS: tuple[tuple[str, int], ...] = (
    ("123.125.108.14", 7709),
    ("123.125.108.90", 7709),
    ("182.118.47.151", 7709),
    ("220.178.55.86", 7709),
    ("202.108.253.139", 80),
    ("119.147.212.81", 7709),
)


def resolve_market(symbol: str) -> int:
    """Return tdx market id: 1 for Shanghai, 0 for Shenzhen."""
    code = symbol.strip()
    if code.startswith(("5", "6", "9")):
        return 1
    return 0


def get_period_config(period: str | None) -> tuple[str, dict[str, Any]]:
    key = (period or DEFAULT_KLINE_PERIOD).strip().lower()
    if key not in KLINE_PERIODS:
        raise ValueError(f"不支持的 K 线周期: {period}")
    return key, KLINE_PERIODS[key]


def _float(value: Any, default: float = 0.0) -> float:
    try:
        if value is None:
            return default
        number = float(value)
        if math.isnan(number) or math.isinf(number):
            return default
        if abs(number) < 1e-8:
            return 0.0
        return number
    except (TypeError, ValueError):
        return default


def bars_to_payload(rows: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    payload: list[dict[str, Any]] = []
    for row in rows or []:
        when = str(row.get("datetime") or "").strip()
        if not when:
            year = int(_float(row.get("year")))
            month = int(_float(row.get("month")))
            day = int(_float(row.get("day")))
            hour = int(_float(row.get("hour")))
            minute = int(_float(row.get("minute")))
            when = f"{year:04d}-{month:02d}-{day:02d} {hour:02d}:{minute:02d}"

        payload.append(
            {
                "time": when,
                "open": _float(row.get("open")),
                "high": _float(row.get("high")),
                "low": _float(row.get("low")),
                "close": _float(row.get("close")),
                "volume": _float(row.get("volume", row.get("vol"))),
                "amount": _float(row.get("amount")),
            }
        )
    return payload


def quote_to_payload(row: dict[str, Any] | None) -> dict[str, Any]:
    row = row or {}
    price = _float(row.get("price"))
    last_close = _float(row.get("last_close"))
    change = price - last_close if last_close else 0.0
    change_percent = change / last_close * 100 if last_close else 0.0

    return {
        "symbol": str(row.get("code") or STOCK_SYMBOL),
        "price": price,
        "last_close": last_close,
        "open": _float(row.get("open")),
        "high": _float(row.get("high")),
        "low": _float(row.get("low")),
        "volume": _float(row.get("volume", row.get("vol"))),
        "amount": _float(row.get("amount")),
        "servertime": str(row.get("servertime") or ""),
        "change": round(change, 6),
        "change_percent": round(change_percent, 6),
        "bids": [
            {"level": level, "price": _float(row.get(f"bid{level}")), "volume": _float(row.get(f"bid_vol{level}"))}
            for level in range(1, 6)
        ],
        "asks": [
            {"level": level, "price": _float(row.get(f"ask{level}")), "volume": _float(row.get(f"ask_vol{level}"))}
            for level in range(1, 6)
        ],
    }


def parse_server(value: str | None) -> tuple[str, int] | None:
    if not value:
        return None
    host, _, port = value.partition(":")
    if not host or not port:
        raise ValueError("服务器格式应为 ip:port，例如 123.125.108.14:7709")
    return host, int(port)


class TdxRealtimeClient:
    def __init__(
        self,
        symbol: str = STOCK_SYMBOL,
        servers: tuple[tuple[str, int], ...] = DEFAULT_SERVERS,
        timeout: float = 4.0,
        bar_count: int = DEFAULT_BAR_COUNT,
    ) -> None:
        self.symbol = symbol
        self.market = resolve_market(symbol)
        self.servers = servers
        self.timeout = timeout
        self.bar_count = max(1, min(int(bar_count), 800))
        self.api: TdxHq_API | None = None
        self.server: tuple[str, int] | None = None
        self.lock = threading.Lock()

    def close(self) -> None:
        if self.api is not None:
            try:
                self.api.close()
            except Exception:
                pass
        self.api = None

    def connect(self) -> None:
        self.close()
        last_error: Exception | None = None

        for host, port in self.servers:
            api = TdxHq_API(heartbeat=True, auto_retry=False, raise_exception=True)
            try:
                api.connect(host, port, time_out=self.timeout)
            except Exception as exc:  # noqa: BLE001 - surface all connection failures
                last_error = exc
                try:
                    api.close()
                except Exception:
                    pass
                continue

            self.api = api
            self.server = (host, port)
            return

        raise RuntimeError(f"无法连接通达信行情服务器: {last_error}")

    def snapshot(self, period: str = DEFAULT_KLINE_PERIOD) -> dict[str, Any]:
        period_key, period_config = get_period_config(period)
        category = int(period_config["category"])

        with self.lock:
            if self.api is None:
                self.connect()

            started = time.perf_counter()
            try:
                assert self.api is not None
                quote_rows = self.api.get_security_quotes([(self.market, self.symbol)]) or []
                bar_rows = self.api.get_security_bars(
                    category,
                    self.market,
                    self.symbol,
                    0,
                    self.bar_count,
                )
            except Exception:
                self.connect()
                assert self.api is not None
                quote_rows = self.api.get_security_quotes([(self.market, self.symbol)]) or []
                bar_rows = self.api.get_security_bars(
                    category,
                    self.market,
                    self.symbol,
                    0,
                    self.bar_count,
                )

            elapsed_ms = round((time.perf_counter() - started) * 1000, 1)
            quote = quote_to_payload(dict(quote_rows[0]) if quote_rows else None)
            bars = bars_to_payload([dict(row) for row in (bar_rows or [])])

        return {
            "symbol": self.symbol,
            "market": self.market,
            "server": f"{self.server[0]}:{self.server[1]}" if self.server else "",
            "latency_ms": elapsed_ms,
            "local_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "period": {"key": period_key, "label": str(period_config["label"])},
            "quote": quote,
            "bars": bars,
        }


def build_html(symbol: str, refresh_seconds: int) -> str:
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{symbol} 实时 K 线</title>
  <style>
    :root {{
      --bg: #f5f7f8;
      --panel: #ffffff;
      --text: #172026;
      --muted: #68767f;
      --line: #d9e0e4;
      --rise: #c9363e;
      --fall: #18805b;
      --ink: #20313a;
      --accent: #145c72;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      min-height: 100vh;
      background: var(--bg);
      color: var(--text);
      font-family: "Microsoft YaHei", "Segoe UI", sans-serif;
      letter-spacing: 0;
    }}
    main {{
      width: min(1280px, calc(100vw - 32px));
      margin: 0 auto;
      padding: 20px 0 24px;
    }}
    .topbar {{
      display: grid;
      grid-template-columns: minmax(220px, 1.2fr) repeat(5, minmax(120px, .8fr));
      gap: 1px;
      border: 1px solid var(--line);
      background: var(--line);
      overflow: hidden;
    }}
    .metric {{
      min-height: 72px;
      padding: 12px 14px;
      background: var(--panel);
    }}
    .label {{
      display: block;
      color: var(--muted);
      font-size: 12px;
      line-height: 18px;
      white-space: nowrap;
    }}
    .value {{
      display: block;
      margin-top: 3px;
      font-variant-numeric: tabular-nums;
      font-size: 22px;
      line-height: 30px;
      font-weight: 650;
      overflow-wrap: anywhere;
    }}
    .symbol .value {{ font-size: 24px; }}
    .rise {{ color: var(--rise); }}
    .fall {{ color: var(--fall); }}
    .layout {{
      display: grid;
      grid-template-columns: minmax(0, 1fr) 300px;
      gap: 16px;
      margin-top: 16px;
      align-items: start;
    }}
    .surface {{
      border: 1px solid var(--line);
      background: var(--panel);
    }}
    .chart-head {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      padding: 12px 14px;
      border-bottom: 1px solid var(--line);
    }}
    .chart-head h1 {{
      margin: 0;
      font-size: 16px;
      line-height: 24px;
      font-weight: 650;
    }}
    .status {{
      color: var(--muted);
      font-size: 12px;
      font-variant-numeric: tabular-nums;
      text-align: right;
    }}
    .chart-title {{
      display: flex;
      align-items: center;
      gap: 14px;
      min-width: 0;
    }}
    .period-tabs {{
      display: inline-flex;
      gap: 1px;
      border: 1px solid var(--line);
      background: var(--line);
    }}
    .period-btn {{
      min-width: 44px;
      border: 0;
      padding: 5px 10px;
      background: #ffffff;
      color: var(--muted);
      font: inherit;
      font-size: 12px;
      line-height: 18px;
      cursor: pointer;
    }}
    .period-btn.active {{
      background: var(--accent);
      color: #ffffff;
      font-weight: 650;
    }}
    .period-btn:focus-visible {{
      outline: 2px solid var(--accent);
      outline-offset: 2px;
    }}
    .chart-wrap {{
      position: relative;
      height: min(62vh, 620px);
      min-height: 420px;
      padding: 10px;
    }}
    canvas {{
      display: block;
      width: 100%;
      height: 100%;
      cursor: crosshair;
    }}
    .hover-tip {{
      position: absolute;
      z-index: 3;
      display: none;
      min-width: 176px;
      padding: 10px 12px;
      border: 1px solid #bfd0d7;
      background: rgba(255, 255, 255, .96);
      box-shadow: 0 10px 28px rgba(24, 38, 45, .16);
      color: var(--text);
      font-size: 12px;
      font-variant-numeric: tabular-nums;
      line-height: 18px;
      pointer-events: none;
    }}
    .tip-title {{
      margin-bottom: 6px;
      color: var(--accent);
      font-weight: 650;
    }}
    .tip-row {{
      display: flex;
      justify-content: space-between;
      gap: 18px;
    }}
    .book {{
      padding: 12px 14px 14px;
    }}
    .book h2 {{
      margin: 0 0 10px;
      font-size: 15px;
      line-height: 24px;
    }}
    table {{
      width: 100%;
      border-collapse: collapse;
      font-size: 13px;
      font-variant-numeric: tabular-nums;
    }}
    th, td {{
      padding: 7px 4px;
      border-bottom: 1px solid var(--line);
      text-align: right;
      white-space: nowrap;
    }}
    th:first-child, td:first-child {{ text-align: left; color: var(--muted); }}
    .empty {{
      padding: 32px 16px;
      color: var(--muted);
      text-align: center;
    }}
    @media (max-width: 920px) {{
      main {{ width: min(100vw - 20px, 720px); padding-top: 10px; }}
      .topbar {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }}
      .layout {{ grid-template-columns: 1fr; }}
      .chart-head {{ align-items: flex-start; flex-direction: column; }}
      .chart-title {{ align-items: flex-start; flex-direction: column; gap: 8px; }}
      .chart-wrap {{ min-height: 360px; height: 56vh; }}
      .value {{ font-size: 19px; }}
    }}
  </style>
</head>
<body>
<main>
  <section class="topbar" aria-label="实时行情">
    <div class="metric symbol"><span class="label">标的</span><span id="symbol" class="value">{symbol}</span></div>
    <div class="metric"><span class="label">最新价</span><span id="price" class="value">--</span></div>
    <div class="metric"><span class="label">涨跌幅</span><span id="change" class="value">--</span></div>
    <div class="metric"><span class="label">成交量</span><span id="volume" class="value">--</span></div>
    <div class="metric"><span class="label">成交额</span><span id="amount" class="value">--</span></div>
    <div class="metric"><span class="label">行情时间</span><span id="quoteTime" class="value">--</span></div>
  </section>

  <section class="layout">
    <section class="surface">
      <div class="chart-head">
        <div class="chart-title">
          <h1 id="chartTitle">日 K 线</h1>
          <div class="period-tabs" aria-label="K线周期">
            <button type="button" class="period-btn" data-period="intraday">日内</button>
            <button type="button" class="period-btn active" data-period="day">日</button>
            <button type="button" class="period-btn" data-period="week">周</button>
            <button type="button" class="period-btn" data-period="month">月</button>
          </div>
        </div>
        <div id="status" class="status">等待行情...</div>
      </div>
      <div class="chart-wrap">
        <canvas id="chart"></canvas>
        <div id="hoverTip" class="hover-tip" aria-hidden="true"></div>
      </div>
    </section>

    <aside class="surface book">
      <h2>五档盘口</h2>
      <table>
        <thead><tr><th>档位</th><th>价格</th><th>量</th></tr></thead>
        <tbody id="asks"></tbody>
        <tbody id="bids"></tbody>
      </table>
    </aside>
  </section>
</main>
<script>
const refreshMs = {int(refresh_seconds) * 1000};
const canvas = document.getElementById("chart");
const ctx = canvas.getContext("2d");
const hoverTip = document.getElementById("hoverTip");
const chartTitle = document.getElementById("chartTitle");
const periodButtons = Array.from(document.querySelectorAll(".period-btn"));
const periodLabels = {{ intraday: "日内", day: "日", week: "周", month: "月" }};
let latestBars = [];
let hoverIndex = null;
let chartState = null;
let currentPeriod = "day";

function fmt(value, digits = 2) {{
  const n = Number(value);
  return Number.isFinite(n) ? n.toFixed(digits) : "--";
}}

function fmtLarge(value) {{
  const n = Number(value);
  if (!Number.isFinite(n)) return "--";
  if (Math.abs(n) >= 100000000) return (n / 100000000).toFixed(2) + " 亿";
  if (Math.abs(n) >= 10000) return (n / 10000).toFixed(2) + " 万";
  return n.toFixed(0);
}}

function setClass(id, pct) {{
  const node = document.getElementById(id);
  node.classList.remove("rise", "fall");
  if (pct > 0) node.classList.add("rise");
  if (pct < 0) node.classList.add("fall");
}}

function setActivePeriod(period) {{
  currentPeriod = period;
  periodButtons.forEach(button => {{
    const active = button.dataset.period === period;
    button.classList.toggle("active", active);
    button.setAttribute("aria-pressed", active ? "true" : "false");
  }});
  chartTitle.textContent = `${{periodLabels[period] || period}} K 线`;
}}

function resizeCanvas() {{
  const dpr = window.devicePixelRatio || 1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = Math.max(1, Math.round(rect.width * dpr));
  canvas.height = Math.max(1, Math.round(rect.height * dpr));
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
}}

function hideHoverTip() {{
  hoverTip.style.display = "none";
  hoverTip.setAttribute("aria-hidden", "true");
}}

function drawChart(bars) {{
  resizeCanvas();
  const rect = canvas.getBoundingClientRect();
  const w = rect.width;
  const h = rect.height;
  ctx.clearRect(0, 0, w, h);
  ctx.fillStyle = "#ffffff";
  ctx.fillRect(0, 0, w, h);

  if (!bars || !bars.length) {{
    chartState = null;
    hideHoverTip();
    ctx.fillStyle = "#68767f";
    ctx.font = "14px Microsoft YaHei, sans-serif";
    ctx.textAlign = "center";
    ctx.fillText("暂无 K 线数据", w / 2, h / 2);
    return;
  }}

  const pad = {{ left: 58, right: 18, top: 18, bottom: 34 }};
  const plotW = w - pad.left - pad.right;
  const plotH = h - pad.top - pad.bottom;
  const highs = bars.map(b => Number(b.high));
  const lows = bars.map(b => Number(b.low));
  let max = Math.max(...highs);
  let min = Math.min(...lows);
  if (max === min) {{ max += 0.01; min -= 0.01; }}
  const span = max - min;
  max += span * 0.08;
  min -= span * 0.08;
  const y = value => pad.top + (max - Number(value)) / (max - min) * plotH;

  ctx.strokeStyle = "#e5eaed";
  ctx.lineWidth = 1;
  ctx.fillStyle = "#68767f";
  ctx.font = "12px Microsoft YaHei, sans-serif";
  ctx.textAlign = "right";
  for (let i = 0; i <= 4; i++) {{
    const yy = pad.top + plotH * i / 4;
    ctx.beginPath();
    ctx.moveTo(pad.left, yy);
    ctx.lineTo(w - pad.right, yy);
    ctx.stroke();
    const price = max - (max - min) * i / 4;
    ctx.fillText(price.toFixed(2), pad.left - 8, yy + 4);
  }}

  const slot = plotW / bars.length;
  const bodyW = Math.max(3, Math.min(11, slot * 0.58));
  chartState = {{ bars, pad, plotW, plotH, max, min, slot, w, h }};
  bars.forEach((bar, index) => {{
    const x = pad.left + slot * index + slot / 2;
    const open = Number(bar.open);
    const close = Number(bar.close);
    const high = Number(bar.high);
    const low = Number(bar.low);
    const rising = close >= open;
    ctx.strokeStyle = rising ? "#c9363e" : "#18805b";
    ctx.fillStyle = ctx.strokeStyle;
    ctx.beginPath();
    ctx.moveTo(x, y(high));
    ctx.lineTo(x, y(low));
    ctx.stroke();
    const top = y(Math.max(open, close));
    const bottom = y(Math.min(open, close));
    const height = Math.max(1, bottom - top);
    ctx.fillRect(x - bodyW / 2, top, bodyW, height);
  }});

  ctx.fillStyle = "#68767f";
  ctx.textAlign = "left";
  ctx.fillText(bars[0].time.slice(11), pad.left, h - 12);
  ctx.textAlign = "right";
  ctx.fillText(bars[bars.length - 1].time.slice(11), w - pad.right, h - 12);
  if (hoverIndex !== null) {{
    drawHoverOverlay(hoverIndex);
  }}
}}

function drawHoverOverlay(index) {{
  if (!chartState || !chartState.bars.length) return;
  const safeIndex = Math.max(0, Math.min(chartState.bars.length - 1, index));
  const bar = chartState.bars[safeIndex];
  const {{ pad, max, min, slot, w, h, plotH }} = chartState;
  const x = pad.left + slot * safeIndex + slot / 2;
  const y = pad.top + (max - Number(bar.close)) / (max - min) * plotH;

  ctx.save();
  ctx.strokeStyle = "#145c72";
  ctx.fillStyle = "#145c72";
  ctx.lineWidth = 1;
  ctx.setLineDash([4, 4]);
  ctx.beginPath();
  ctx.moveTo(x, pad.top);
  ctx.lineTo(x, h - pad.bottom);
  ctx.moveTo(pad.left, y);
  ctx.lineTo(w - pad.right, y);
  ctx.stroke();
  ctx.setLineDash([]);
  ctx.beginPath();
  ctx.arc(x, y, 3, 0, Math.PI * 2);
  ctx.fill();
  ctx.restore();
}}

function showHoverTip(index, event) {{
  if (!chartState || !chartState.bars[index]) return;
  const bar = chartState.bars[index];
  hoverTip.innerHTML = `
    <div class="tip-title">${{bar.time}}</div>
    <div class="tip-row"><span>开</span><strong>${{fmt(bar.open)}}</strong></div>
    <div class="tip-row"><span>高</span><strong>${{fmt(bar.high)}}</strong></div>
    <div class="tip-row"><span>低</span><strong>${{fmt(bar.low)}}</strong></div>
    <div class="tip-row"><span>收</span><strong>${{fmt(bar.close)}}</strong></div>
    <div class="tip-row"><span>量</span><strong>${{fmtLarge(bar.volume)}}</strong></div>
    <div class="tip-row"><span>额</span><strong>${{fmtLarge(bar.amount)}}</strong></div>
  `;

  const wrapRect = canvas.parentElement.getBoundingClientRect();
  const tipWidth = 190;
  const tipHeight = 158;
  let left = event.clientX - wrapRect.left + 14;
  let top = event.clientY - wrapRect.top + 14;
  if (left + tipWidth > wrapRect.width) left = event.clientX - wrapRect.left - tipWidth - 14;
  if (top + tipHeight > wrapRect.height) top = event.clientY - wrapRect.top - tipHeight - 14;
  hoverTip.style.left = `${{Math.max(8, left)}}px`;
  hoverTip.style.top = `${{Math.max(8, top)}}px`;
  hoverTip.style.display = "block";
  hoverTip.setAttribute("aria-hidden", "false");
}}

function handleChartHover(event) {{
  if (!chartState || !chartState.bars.length) return;
  const rect = canvas.getBoundingClientRect();
  const x = event.clientX - rect.left;
  const y = event.clientY - rect.top;
  const {{ pad, slot, w, h, bars }} = chartState;
  if (x < pad.left || x > w - pad.right || y < pad.top || y > h - pad.bottom) {{
    hoverIndex = null;
    hideHoverTip();
    drawChart(latestBars);
    return;
  }}

  hoverIndex = Math.max(0, Math.min(bars.length - 1, Math.floor((x - pad.left) / slot)));
  drawChart(latestBars);
  showHoverTip(hoverIndex, event);
}}

function renderBook(rows, target, side) {{
  const tbody = document.getElementById(target);
  tbody.innerHTML = "";
  const data = side === "ask" ? [...rows].reverse() : rows;
  data.forEach(item => {{
    const tr = document.createElement("tr");
    tr.innerHTML = `<td>${{side === "ask" ? "卖" : "买"}}${{item.level}}</td><td class="${{side === "ask" ? "rise" : "fall"}}">${{fmt(item.price)}}</td><td>${{fmtLarge(item.volume)}}</td>`;
    tbody.appendChild(tr);
  }});
}}

async function refresh() {{
  const status = document.getElementById("status");
  try {{
    const response = await fetch(`/api/snapshot?period=${{currentPeriod}}`, {{ cache: "no-store" }});
    if (!response.ok) throw new Error(`HTTP ${{response.status}}`);
    const data = await response.json();
    const quote = data.quote || {{}};
    if (data.period && data.period.key) {{
      setActivePeriod(data.period.key);
    }}
    document.getElementById("symbol").textContent = data.symbol || "{symbol}";
    document.getElementById("price").textContent = fmt(quote.price);
    document.getElementById("change").textContent = `${{fmt(quote.change)}} / ${{fmt(quote.change_percent)}}%`;
    document.getElementById("volume").textContent = fmtLarge(quote.volume);
    document.getElementById("amount").textContent = fmtLarge(quote.amount);
    document.getElementById("quoteTime").textContent = quote.servertime || data.local_time || "--";
    setClass("price", quote.change_percent || 0);
    setClass("change", quote.change_percent || 0);
    renderBook(quote.asks || [], "asks", "ask");
    renderBook(quote.bids || [], "bids", "bid");
    latestBars = data.bars || [];
    if (hoverIndex !== null && hoverIndex >= latestBars.length) hoverIndex = null;
    drawChart(latestBars);
    status.textContent = `本地 ${{data.local_time}} · ${{data.server}} · ${{data.latency_ms}} ms`;
  }} catch (error) {{
    status.textContent = `行情请求失败：${{error.message}}`;
    latestBars = [];
    hoverIndex = null;
    hideHoverTip();
    drawChart([]);
  }}
}}

periodButtons.forEach(button => {{
  button.addEventListener("click", () => {{
    const nextPeriod = button.dataset.period;
    if (!nextPeriod || nextPeriod === currentPeriod) return;
    hoverIndex = null;
    hideHoverTip();
    setActivePeriod(nextPeriod);
    refresh();
  }});
}});
canvas.addEventListener("mousemove", handleChartHover);
canvas.addEventListener("mouseleave", () => {{
  hoverIndex = null;
  hideHoverTip();
  drawChart(latestBars);
}});
window.addEventListener("resize", () => drawChart(latestBars));
refresh();
setInterval(refresh, refreshMs);
</script>
</body>
</html>
"""


class RealtimeHandler(BaseHTTPRequestHandler):
    client: TdxRealtimeClient
    html: str

    def log_message(self, fmt: str, *args: Any) -> None:
        return

    def _send(self, status: HTTPStatus, body: bytes, content_type: str) -> None:
        self.send_response(status.value)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802 - stdlib callback name
        parsed = urlparse(self.path)
        path = parsed.path
        if path == "/":
            self._send(HTTPStatus.OK, self.html.encode("utf-8"), "text/html; charset=utf-8")
            return
        if path == "/api/snapshot":
            try:
                period = parse_qs(parsed.query).get("period", [DEFAULT_KLINE_PERIOD])[0]
                payload = self.client.snapshot(period=period)
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self._send(HTTPStatus.OK, body, "application/json; charset=utf-8")
            except ValueError as exc:
                body = json.dumps({"error": str(exc)}, ensure_ascii=False).encode("utf-8")
                self._send(HTTPStatus.BAD_REQUEST, body, "application/json; charset=utf-8")
            except Exception as exc:  # noqa: BLE001 - send useful browser error
                body = json.dumps({"error": str(exc)}, ensure_ascii=False).encode("utf-8")
                self._send(HTTPStatus.INTERNAL_SERVER_ERROR, body, "application/json; charset=utf-8")
            return
        self._send(HTTPStatus.NOT_FOUND, b"not found", "text/plain; charset=utf-8")


def run_server(client: TdxRealtimeClient, host: str, port: int, refresh_seconds: int) -> None:
    RealtimeHandler.client = client
    RealtimeHandler.html = build_html(client.symbol, refresh_seconds)
    server = ThreadingHTTPServer((host, port), RealtimeHandler)
    print(f"{client.symbol} 实时 K 线服务已启动: http://{host}:{port}")
    print("按 Ctrl+C 停止。")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        client.close()
        server.server_close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=f"{STOCK_SYMBOL} 实时行情和日/周/月 K 线演示")
    parser.add_argument("symbol", nargs="?", help=f"股票代码，例如 600367；不传时默认读取代码配置项 {STOCK_SYMBOL}")
    parser.add_argument("--symbol", dest="symbol_option", help="股票代码，兼容旧用法；优先级高于位置参数")
    parser.add_argument("--host", default="127.0.0.1", help="本地服务监听地址")
    parser.add_argument("--port", type=int, default=8765, help="本地服务端口")
    parser.add_argument("--tdx-server", help="指定通达信服务器，格式 ip:port")
    parser.add_argument("--timeout", type=float, default=4.0, help="行情服务器连接超时秒数")
    parser.add_argument("--bars", type=int, default=DEFAULT_BAR_COUNT, help="返回 K 线根数，最大 800")
    parser.add_argument("--period", choices=tuple(KLINE_PERIODS), default=DEFAULT_KLINE_PERIOD, help="抓取周期")
    parser.add_argument("--refresh", type=int, default=DEFAULT_REFRESH_SECONDS, help="网页刷新间隔秒数")
    parser.add_argument("--once", action="store_true", help="只抓取一次 JSON 快照，不启动网页")
    return parser


def choose_symbol(args: argparse.Namespace) -> str:
    symbol = args.symbol_option or args.symbol or STOCK_SYMBOL
    return symbol.strip()


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    symbol = choose_symbol(args)

    preferred = parse_server(args.tdx_server)
    servers = (preferred,) + DEFAULT_SERVERS if preferred else DEFAULT_SERVERS
    client = TdxRealtimeClient(symbol=symbol, servers=servers, timeout=args.timeout, bar_count=args.bars)

    if args.once:
        print(json.dumps(client.snapshot(period=args.period), ensure_ascii=False, indent=2))
        client.close()
        return

    run_server(client, args.host, args.port, args.refresh)


if __name__ == "__main__":
    main()
