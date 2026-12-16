import json, socket, time, redis
from concurrent.futures import ThreadPoolExecutor
from fastapi import FastAPI
from fastapi.responses import HTMLResponse

app = FastAPI()
pool = ThreadPoolExecutor(max_workers=12)

DEVICES = [f"sensor-ottawa-0{i}" for i in range(1, 7)]
SLOT_CACHE = {}

VMS = [
    ("vm-iot-01", "10.97.0.129", 22),
    ("vm-edge-01", "10.97.0.204", 9000),
    ("vm-edge-02", "10.97.0.31", 9000),
    ("vm-worker-01", "10.97.0.74", 4369),
    ("vm-worker-02", "10.97.0.220", 4369),
    ("vm-redis-01", "10.97.0.67", 7000),
    ("vm-redis-02", "10.97.0.229", 7000),
    ("vm-redis-03", "10.97.0.71", 7000),
]

def check_port(item):
    name, ip, port = item
    try:
        with socket.create_connection((ip, port), timeout=0.15):
            return {"name": name, "ip": ip, "up": True}
    except Exception:
        return {"name": name, "ip": ip, "up": False}

def read_from(host, port, key):
    r = redis.Redis(host=host, port=port, decode_responses=True, socket_timeout=0.35, socket_connect_timeout=0.35)
    return r.xrevrange(key, count=30), r.xlen(key)

def fetch_sensor(dev, online_ips):
    key = f"iot:5g:telemetry:{dev}"
    candidates = []
    if dev in SLOT_CACHE:
        candidates.append(SLOT_CACHE[dev])
    for ip in online_ips:
        for port in (7000, 7001):
            if (ip, port) not in candidates:
                candidates.append((ip, port))

    entries, total = [], 0
    for host, port in candidates:
        try:
            entries, total = read_from(host, port, key)
            SLOT_CACHE[dev] = (host, port)
            break
        except redis.exceptions.ResponseError as e:
            msg = str(e)
            if msg.startswith("MOVED "):
                m_host, m_port = msg.split()[2].split(":")
                m_port = int(m_port)
                try:
                    entries, total = read_from(m_host, m_port, key)
                    SLOT_CACHE[dev] = (m_host, m_port)
                    break
                except Exception:
                    continue
        except Exception:
            continue

    points = []
    for _stream_id, fields in reversed(entries):
        data = json.loads(fields.get("payload", "{}"))
        points.append({
            "seq": data.get("seq"),
            "temp_c": data.get("temp_c"),
            "rsrp_dbm": data.get("rsrp_dbm"),
        })
    latest_seq = points[-1]["seq"] if points else 0
    return dev, {"total": total, "latest_seq": latest_seq, "points": points}

@app.get("/api/telemetry")
def get_telemetry():
    cluster_health = list(pool.map(check_port, VMS))
    online_ips = [
        n["ip"] for n in cluster_health
        if n["name"].startswith("vm-redis-") and n["up"]
    ]
    sensor_results = dict(pool.map(lambda d: fetch_sensor(d, online_ips), DEVICES))

    # Frame-sync alignment: if a write batch is mid-flight, wait 30ms so all 6 sensors align on the same seq
    seqs = [v["latest_seq"] for v in sensor_results.values() if v["latest_seq"] > 0]
    if len(set(seqs)) > 1:
        time.sleep(0.03)
        sensor_results = dict(pool.map(lambda d: fetch_sensor(d, online_ips), DEVICES))

    return {"cluster": cluster_health, "sensors": sensor_results}

@app.get("/", response_class=HTMLResponse)
def index():
    return """<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>8-VM High-Availability 5G IoT Cluster</title>
  <style>
    body { font-family: system-ui, sans-serif; background: #0f172a; color: #f8fafc; margin: 24px; }
    h1 { color: #38bdf8; margin: 0 0 6px 0; }
    .sub { color: #94a3b8; margin-bottom: 16px; font-size: 14px; }
    .health-bar { display: flex; flex-wrap: wrap; gap: 10px; margin-bottom: 22px; background: #1e293b; padding: 12px 16px; border-radius: 10px; border: 1px solid #334155; }
    .node { padding: 5px 12px; border-radius: 8px; font-size: 13px; font-weight: 600; display: flex; align-items: center; gap: 6px; }
    .up { background: #064e3b; color: #6ee7b7; border: 1px solid #059669; }
    .down { background: #7f1d1d; color: #fca5a5; border: 1px solid #dc2626; }
    .dot { width: 8px; height: 8px; border-radius: 50%; }
    .up .dot { background: #10b981; }
    .down .dot { background: #ef4444; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(380px, 1fr)); gap: 18px; }
    .card { background: #1e293b; border-radius: 10px; padding: 16px; border: 1px solid #334155; }
    .top { display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px; }
    .badge { background: #0284c7; padding: 3px 10px; border-radius: 999px; font-size: 12px; font-weight: 600; }
    .metrics { display: flex; gap: 16px; font-size: 14px; margin-bottom: 12px; }
    .temp { color: #38bdf8; font-weight: 600; }
    .rsrp { color: #fb7185; font-weight: 600; }
    canvas { width: 100%; height: 110px; background: #0f172a; border-radius: 6px; display: block; }
  </style>
</head>
<body>
  <h1>8-VM High-Availability 5G IoT Cluster</h1>
  <div class="sub">vm-iot-01 (5G APN) &rarr; HAProxy (.1:9000) &rarr; Erlang Gateways &rarr; Erlang Workers &rarr; Cross-VM Redis Cluster</div>
  <div class="health-bar" id="health"></div>
  <div class="grid" id="grid"></div>

  <script>
    function drawLine(ctx, values, min, max, color, w, h) {
      if (values.length < 2) return;
      ctx.strokeStyle = color;
      ctx.lineWidth = 2.2;
      ctx.beginPath();
      values.forEach((v, i) => {
        const x = (i / (values.length - 1)) * (w - 20) + 10;
        const norm = (v - min) / (max - min || 1);
        const y = h - 12 - norm * (h - 24);
        if (i === 0) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      });
      ctx.stroke();
    }

    async function refresh() {
      try {
        const res = await fetch('/api/telemetry');
        const payload = await res.json();

        const healthDiv = document.getElementById('health');
        healthDiv.innerHTML = payload.cluster.map(n => `
          <div class="node ${n.up ? 'up' : 'down'}">
            <span class="dot"></span>${n.name} (${n.up ? 'ONLINE' : 'DOWN'})
          </div>
        `).join('');

        const grid = document.getElementById('grid');
        for (const [dev, info] of Object.entries(payload.sensors)) {
          let card = document.getElementById('card-' + dev);
          if (!card) {
            card = document.createElement('div');
            card.className = 'card';
            card.id = 'card-' + dev;
            card.innerHTML = `
              <div class="top">
                <strong>${dev}</strong>
                <span class="badge" id="cnt-${dev}">0 msgs</span>
              </div>
              <div class="metrics" id="met-${dev}">Waiting for stream...</div>
              <canvas id="cvs-${dev}" width="400" height="110"></canvas>
            `;
            grid.appendChild(card);
          }

          document.getElementById('cnt-' + dev).textContent = info.total + ' msgs';
          const pts = info.points || [];
          if (pts.length > 0) {
            const last = pts[pts.length - 1];
            document.getElementById('met-' + dev).innerHTML = `
              <span>Seq: <strong>#${last.seq}</strong></span>
              <span class="temp">Temp: ${last.temp_c} &deg;C</span>
              <span class="rsrp">5G RSRP: ${last.rsrp_dbm} dBm</span>
            `;
            const cvs = document.getElementById('cvs-' + dev);
            const ctx = cvs.getContext('2d');
            ctx.clearRect(0, 0, cvs.width, cvs.height);
            drawLine(ctx, pts.map(p => p.temp_c), -15, 5, '#38bdf8', cvs.width, cvs.height);
            drawLine(ctx, pts.map(p => p.rsrp_dbm), -105, -65, '#fb7185', cvs.width, cvs.height);
          }
        }
      } catch (err) {
        console.error(err);
      }
    }
    refresh();
    setInterval(refresh, 1000);
  </script>
</body>
</html>"""
