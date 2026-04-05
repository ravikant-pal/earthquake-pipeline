"""
viz/app.py — live earthquake map server.

Two routes:
  GET /              → serves the HTML map page (Leaflet + heatmap layer)
  GET /api/earthquakes → returns GeoJSON from earthquakes_raw (last 30 days)
  GET /api/stats       → returns summary counts by mag_bin for the info panel

Flask runs on port 8050 inside Docker, mapped to localhost:8050 on the host.
"""

import json
import logging
import os
import sys
from datetime import datetime, timezone

from flask import Flask, jsonify, render_template_string

sys.path.insert(0, "/opt/airflow/scripts")
sys.path.insert(0, "/scripts")
try:
    from db import get_connection
except ImportError:
    sys.path.insert(0, os.path.dirname(__file__))
    from db import get_connection

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

app = Flask(__name__)


# ── Queries ───────────────────────────────────────────────────────────────────

EARTHQUAKES_QUERY = """
    SELECT
        usgs_id,
        ROUND(magnitude::numeric, 2)      AS magnitude,
        mag_type,
        place,
        event_time AT TIME ZONE 'UTC'     AS event_time,
        ROUND(latitude::numeric,  5)      AS latitude,
        ROUND(longitude::numeric, 5)      AS longitude,
        ROUND(depth_km::numeric,  1)      AS depth_km,
        tsunami,
        CASE
            WHEN magnitude <  2.0 THEN 'micro'
            WHEN magnitude <  4.0 THEN 'minor'
            WHEN magnitude <  6.0 THEN 'moderate'
            WHEN magnitude <  8.0 THEN 'strong'
            ELSE                       'major'
        END AS mag_bin
    FROM  earthquakes_raw
    WHERE magnitude  IS NOT NULL
      AND latitude   IS NOT NULL
      AND longitude  IS NOT NULL
      AND event_time >= NOW() - INTERVAL '30 days'
    ORDER BY event_time DESC
    LIMIT 5000;
"""

STATS_QUERY = """
    SELECT
        CASE
            WHEN magnitude <  2.0 THEN 'micro'
            WHEN magnitude <  4.0 THEN 'minor'
            WHEN magnitude <  6.0 THEN 'moderate'
            WHEN magnitude <  8.0 THEN 'strong'
            ELSE                       'major'
        END                          AS mag_bin,
        COUNT(*)                     AS count,
        ROUND(MAX(magnitude)::numeric, 1) AS max_mag
    FROM  earthquakes_raw
    WHERE event_time >= NOW() - INTERVAL '30 days'
      AND magnitude IS NOT NULL
    GROUP BY 1
    ORDER BY MAX(magnitude) DESC;
"""


def query_db(sql):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        conn.close()


# ── API routes ────────────────────────────────────────────────────────────────

@app.route("/api/earthquakes")
def api_earthquakes():
    rows = query_db(EARTHQUAKES_QUERY)
    features = []
    for r in rows:
        features.append({
            "type": "Feature",
            "geometry": {
                "type": "Point",
                "coordinates": [float(r["longitude"]), float(r["latitude"])],
            },
            "properties": {
                "usgs_id":   r["usgs_id"],
                "magnitude": float(r["magnitude"]) if r["magnitude"] else None,
                "mag_type":  r["mag_type"],
                "mag_bin":   r["mag_bin"],
                "place":     r["place"],
                "time":      r["event_time"].isoformat() if r["event_time"] else None,
                "depth_km":  float(r["depth_km"]) if r["depth_km"] else None,
                "tsunami":   int(r["tsunami"]) if r["tsunami"] is not None else 0,
            },
        })
    log.info("Served %d earthquake features", len(features))
    return jsonify({"type": "FeatureCollection", "features": features})


@app.route("/api/stats")
def api_stats():
    rows = query_db(STATS_QUERY)
    total = sum(r["count"] for r in rows)
    return jsonify({
        "total": total,
        "by_bin": rows,
        "as_of": datetime.now(tz=timezone.utc).isoformat(),
    })


# ── HTML map page ─────────────────────────────────────────────────────────────

MAP_HTML = """<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8"/>
  <title>Earthquake Pipeline — Live Map</title>
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css"/>
  <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
  <script src="https://unpkg.com/leaflet.heat@0.2.0/dist/leaflet-heat.js"></script>
  <style>
    * { margin: 0; padding: 0; box-sizing: border-box; }
    body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif; background: #0f1117; color: #e0e0e0; }
    #map { position: absolute; inset: 0; }

    #panel {
      position: absolute; top: 16px; left: 16px; z-index: 1000;
      background: rgba(15,17,23,0.92); border: 1px solid #2a2d3a;
      border-radius: 10px; padding: 16px 18px; min-width: 220px;
      backdrop-filter: blur(8px);
    }
    #panel h2 { font-size: 14px; font-weight: 600; color: #fff; margin-bottom: 4px; }
    #panel .sub { font-size: 11px; color: #888; margin-bottom: 14px; }

    .stat-row { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; }
    .bin-label { font-size: 12px; display: flex; align-items: center; gap: 6px; }
    .bin-dot { width: 9px; height: 9px; border-radius: 50%; flex-shrink: 0; }
    .bin-count { font-size: 12px; font-weight: 500; color: #ccc; }
    .total-row { border-top: 1px solid #2a2d3a; margin-top: 10px; padding-top: 10px; display: flex; justify-content: space-between; }
    .total-label { font-size: 12px; color: #888; }
    .total-count { font-size: 13px; font-weight: 600; color: #fff; }

    #toggle-row { margin-top: 14px; border-top: 1px solid #2a2d3a; padding-top: 12px; display: flex; flex-direction: column; gap: 8px; }
    .toggle { display: flex; align-items: center; gap: 8px; font-size: 12px; color: #aaa; cursor: pointer; }
    .toggle input { cursor: pointer; accent-color: #e3611c; }

    #updated { font-size: 10px; color: #555; margin-top: 12px; }

    .leaflet-popup-content-wrapper { background: #1a1d27; border: 1px solid #2a2d3a; color: #ddd; border-radius: 8px; }
    .leaflet-popup-tip { background: #1a1d27; }
    .popup-title { font-weight: 600; font-size: 13px; margin-bottom: 6px; color: #fff; }
    .popup-row { font-size: 12px; display: flex; justify-content: space-between; gap: 16px; margin: 2px 0; }
    .popup-key { color: #888; }
    .popup-val { color: #ddd; font-weight: 500; }
  </style>
</head>
<body>

<div id="map"></div>

<div id="panel">
  <h2>Earthquake Pipeline</h2>
  <div class="sub">Live data from USGS · last 30 days</div>

  <div id="stats-bins"></div>
  <div class="total-row">
    <span class="total-label">Total events</span>
    <span class="total-count" id="total-count">—</span>
  </div>

  <div id="toggle-row">
    <label class="toggle">
      <input type="checkbox" id="toggle-heat" checked> Heatmap layer
    </label>
    <label class="toggle">
      <input type="checkbox" id="toggle-points"> Point layer
    </label>
  </div>

  <div id="updated"></div>
</div>

<script>
const BIN_COLORS = {
  major:    '#C70039',
  strong:   '#E3611C',
  moderate: '#F1920E',
  minor:    '#FFC300',
  micro:    '#888888',
};
const BIN_ORDER = ['major','strong','moderate','minor','micro'];

const map = L.map('map', { zoomControl: true }).setView([20, 0], 2);

L.tileLayer('https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}{r}.png', {
  attribution: '&copy; <a href="https://carto.com/">CARTO</a> &copy; <a href="https://openstreetmap.org">OSM</a>',
  maxZoom: 18,
}).addTo(map);

let heatLayer = null;
let pointLayer = L.layerGroup();
let allFeatures = [];

function buildPopup(p) {
  const tsunami = p.tsunami ? '<span style="color:#e3611c">Yes</span>' : 'No';
  return `<div class="popup-title">${p.place || 'Unknown location'}</div>
    <div class="popup-row"><span class="popup-key">Magnitude</span><span class="popup-val">${p.magnitude} ${p.mag_type||''}</span></div>
    <div class="popup-row"><span class="popup-key">Depth</span><span class="popup-val">${p.depth_km ?? '—'} km</span></div>
    <div class="popup-row"><span class="popup-key">Category</span><span class="popup-val">${p.mag_bin}</span></div>
    <div class="popup-row"><span class="popup-key">Tsunami</span><span class="popup-val">${tsunami}</span></div>
    <div class="popup-row"><span class="popup-key">Time (UTC)</span><span class="popup-val">${p.time ? p.time.replace('T',' ').slice(0,19) : '—'}</span></div>
    <div class="popup-row"><span class="popup-key">ID</span><span class="popup-val">${p.usgs_id}</span></div>`;
}

function renderLayers(features) {
  allFeatures = features;

  // Heatmap: [lat, lng, intensity] — use magnitude as weight
  const heatPoints = features.map(f => {
    const [lng, lat] = f.geometry.coordinates;
    const intensity = Math.min((f.properties.magnitude || 1) / 8, 1);
    return [lat, lng, intensity];
  });

  if (heatLayer) map.removeLayer(heatLayer);
  heatLayer = L.heatLayer(heatPoints, {
    radius: 22, blur: 18, maxZoom: 10, max: 1.0,
    gradient: { 0.2: '#5A1846', 0.4: '#C70039', 0.6: '#E3611C', 0.8: '#F1920E', 1.0: '#FFC300' },
  });
  if (document.getElementById('toggle-heat').checked) heatLayer.addTo(map);

  // Points layer
  pointLayer.clearLayers();
  features.forEach(f => {
    const [lng, lat] = f.geometry.coordinates;
    const p = f.properties;
    const color = BIN_COLORS[p.mag_bin] || '#888';
    const radius = Math.max(3, (p.magnitude || 1) * 1.8);
    const circle = L.circleMarker([lat, lng], {
      radius, color, fillColor: color,
      fillOpacity: 0.75, weight: 0.5, opacity: 0.9,
    }).bindPopup(buildPopup(p), { maxWidth: 260 });
    pointLayer.addLayer(circle);
  });
  if (document.getElementById('toggle-points').checked) pointLayer.addTo(map);
}

function renderStats(data) {
  document.getElementById('total-count').textContent = data.total.toLocaleString();
  const container = document.getElementById('stats-bins');
  const byBin = {};
  data.by_bin.forEach(r => byBin[r.mag_bin] = r);
  container.innerHTML = BIN_ORDER.map(bin => {
    const r = byBin[bin];
    if (!r) return '';
    return `<div class="stat-row">
      <span class="bin-label">
        <span class="bin-dot" style="background:${BIN_COLORS[bin]}"></span>
        ${bin} (max ${r.max_mag})
      </span>
      <span class="bin-count">${r.count.toLocaleString()}</span>
    </div>`;
  }).join('');
  const t = new Date(data.as_of);
  document.getElementById('updated').textContent =
    'Updated ' + t.toUTCString().slice(0, 25);
}

async function loadData() {
  try {
    const [geoResp, statsResp] = await Promise.all([
      fetch('/api/earthquakes'), fetch('/api/stats')
    ]);
    const geo   = await geoResp.json();
    const stats = await statsResp.json();
    renderLayers(geo.features);
    renderStats(stats);
  } catch (e) {
    console.error('Failed to load data:', e);
  }
}

document.getElementById('toggle-heat').addEventListener('change', e => {
  if (e.target.checked) heatLayer && heatLayer.addTo(map);
  else heatLayer && map.removeLayer(heatLayer);
});
document.getElementById('toggle-points').addEventListener('change', e => {
  if (e.target.checked) pointLayer.addTo(map);
  else map.removeLayer(pointLayer);
});

// Load on startup, then refresh every 5 minutes
loadData();
setInterval(loadData, 5 * 60 * 1000);
</script>
</body>
</html>"""

@app.route("/")
def index():
    return MAP_HTML


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8050, debug=False)