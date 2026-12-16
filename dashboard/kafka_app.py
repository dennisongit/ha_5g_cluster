import json
from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse
from kafka import KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient

app = FastAPI()
KAFKA_BROKERS = ["10.97.0.235:9092", "10.97.0.102:9092", "10.97.0.79:9092"]
BROKERS_META = [
    {"id": 1, "name": "vm-kafka-01", "ip": "10.97.0.235"},
    {"id": 2, "name": "vm-kafka-02", "ip": "10.97.0.102"},
    {"id": 3, "name": "vm-kafka-03", "ip": "10.97.0.79"},
]
TOPIC = "iot.5g.telemetry"
DEVICES = [f"sensor-ottawa-0{i}" for i in range(1, 7)]

@app.get("/api/cluster")
def get_cluster_status():
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=KAFKA_BROKERS,
            request_timeout_ms=1500,
            api_version_auto_timeout_ms=1500,
        )
        cluster_info = admin.describe_cluster()
        controller_id = cluster_info.get("controller_id")
        online_ids = {b["node_id"] for b in cluster_info.get("brokers", [])}

        topics = admin.describe_topics([TOPIC])
        admin.close()

        partitions = []
        if topics:
            for p in sorted(topics[0].get("partitions", []), key=lambda x: x["partition"]):
                partitions.append({
                    "partition": p["partition"],
                    "leader": p["leader"],
                    "replicas": p["replicas"],
                    "isr": p["isr"],
                })

        brokers = [
            {
                **b,
                "online": b["id"] in online_ids,
                "is_controller": b["id"] == controller_id,
            }
            for b in BROKERS_META
        ]
        return {"ok": True, "controller_id": controller_id, "brokers": brokers, "partitions": partitions}
    except Exception as e:
        return {"ok": False, "error": str(e), "brokers": BROKERS_META, "partitions": []}

@app.get("/api/history")
def get_history(limit: int = Query(150, ge=10, le=5000), from_beginning: bool = False):
    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BROKERS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=600,
    )
    part_ids = consumer.partitions_for_topic(TOPIC) or [0]
    partitions = [TopicPartition(TOPIC, p) for p in sorted(part_ids)]
    consumer.assign(partitions)

    begin_offsets = consumer.beginning_offsets(partitions)
    end_offsets = consumer.end_offsets(partitions)
    total_retained = sum(end_offsets[tp] - begin_offsets[tp] for tp in partitions)

    if from_beginning:
        consumer.seek_to_beginning(*partitions)
    else:
        per_part = max(10, limit // len(partitions))
        for tp in partitions:
            consumer.seek(tp, max(begin_offsets[tp], end_offsets[tp] - per_part))

    history = {dev: [] for dev in DEVICES}
    fetched = 0
    for msg in consumer:
        data = msg.value
        dev = data.get("device_id")
        if dev in history:
            history[dev].append({
                "partition": msg.partition,
                "offset": msg.offset,
                "seq": data.get("seq"),
                "temp_c": data.get("temp_c"),
                "rsrp_dbm": data.get("rsrp_dbm"),
            })
            fetched += 1
    consumer.close()
    for dev in history:
        history[dev].sort(key=lambda x: x.get("seq") or 0)
    return {"total_retained": total_retained, "fetched": fetched, "devices": history}

@app.get("/", response_class=HTMLResponse)
def index():
    return """<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>Kafka Historical & HA Cluster Dashboard</title>
  <style>
    body { font-family: system-ui, sans-serif; background: #090d16; color: #f8fafc; margin: 24px; }
    h1 { color: #f59e0b; margin: 0 0 6px 0; }
    .sub { color: #94a3b8; margin-bottom: 16px; font-size: 14px; }
    .cluster-box { background: #111827; border: 1px solid #334155; border-radius: 10px; padding: 14px 16px; margin-bottom: 18px; }
    .cluster-title { font-size: 13px; font-weight: 700; color: #cbd5e1; text-transform: uppercase; letter-spacing: 0.05em; margin-bottom: 10px; display: flex; justify-content: space-between; }
    .brokers { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 10px; margin-bottom: 12px; }
    .broker { background: #1e293b; border-radius: 8px; padding: 10px 12px; border-left: 4px solid #22c55e; display: flex; justify-content: space-between; align-items: center; }
    .broker.down { border-left-color: #ef4444; opacity: 0.75; }
    .pill { font-size: 11px; font-weight: 700; padding: 2px 8px; border-radius: 999px; }
    .pill.up { background: rgba(34, 197, 94, 0.2); color: #4ade80; }
    .pill.down { background: rgba(239, 68, 68, 0.2); color: #f87171; }
    .pill.ctrl { background: rgba(245, 158, 11, 0.2); color: #fbbf24; margin-left: 6px; }
    .parts { display: grid; grid-template-columns: repeat(auto-fit, minmax(155px, 1fr)); gap: 8px; }
    .part { background: #0f172a; border: 1px solid #1e293b; border-radius: 6px; padding: 8px 10px; font-size: 12px; }
    .part.degraded { border-color: #f59e0b; }
    .controls { display: flex; flex-wrap: wrap; gap: 12px; align-items: center; margin-bottom: 18px; background: #1e293b; padding: 12px 16px; border-radius: 8px; border: 1px solid #334155; }
    button, select { background: #334155; color: #fff; border: 1px solid #475569; padding: 7px 14px; border-radius: 6px; cursor: pointer; font-weight: 600; }
    button:hover { background: #f59e0b; color: #000; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(380px, 1fr)); gap: 16px; }
    .card { background: #1e293b; border-radius: 10px; padding: 16px; border: 1px solid #334155; }
    .meta { color: #94a3b8; font-size: 13px; margin: 6px 0 8px 0; }
    canvas { width: 100%; height: 120px; background: #0f172a; border-radius: 6px; display: block; }
  </style>
</head>
<body>
  <h1>Kafka Historical Replay &amp; HA Cluster Dashboard (Port 8091)</h1>
  <div class="sub">3-Node KRaft Quorum (10.97.0.235, 10.97.0.102, 10.97.0.79 | RF=3 | min.insync.replicas=2)</div>

  <div class="cluster-box">
    <div class="cluster-title">
      <span>Live Kafka Broker Quorum &amp; Partition Topology (Auto-refreshing 2s)</span>
      <span id="quorum-badge" style="color:#4ade80;">Checking quorum...</span>
    </div>
    <div class="brokers" id="brokers"></div>
    <div class="parts" id="parts"></div>
  </div>

  <div class="controls">
    <label>Window:
      <select id="limit">
        <option value="60">Last 60 Logs</option>
        <option value="300" selected>Last 300 Logs</option>
        <option value="1500">Last 1,500 Logs</option>
      </select>
    </label>
    <button onclick="loadHistory(false)">Fetch Recent Window</button>
    <button onclick="loadHistory(true)">Rewind to Earliest Log</button>
    <span id="status" style="color:#f59e0b; font-size:13px; font-weight:600;"></span>
  </div>
  <div class="grid" id="grid"></div>

  <script>
    async function refreshCluster() {
      try {
        const res = await fetch('/api/cluster');
        const data = await res.json();
        const bDiv = document.getElementById('brokers');
        const pDiv = document.getElementById('parts');
        const qBadge = document.getElementById('quorum-badge');

        if (!data.ok) {
          qBadge.textContent = 'Quorum Unreachable';
          qBadge.style.color = '#f87171';
          return;
        }

        const upCount = data.brokers.filter(b => b.online).length;
        qBadge.textContent = `${upCount}/3 Brokers Online | Active Controller: Node ${data.controller_id}`;
        qBadge.style.color = upCount === 3 ? '#4ade80' : '#fbbf24';

        bDiv.innerHTML = data.brokers.map(b => `
          <div class="broker ${b.online ? '' : 'down'}">
            <div>
              <strong>Node ${b.id} (${b.name})</strong>
              ${b.is_controller ? '<span class="pill ctrl">CONTROLLER</span>' : ''}
              <div style="font-size:12px;color:#94a3b8;margin-top:2px;">${b.ip}:9092</div>
            </div>
            <span class="pill ${b.online ? 'up' : 'down'}">${b.online ? 'ONLINE' : 'OFFLINE'}</span>
          </div>
        `).join('');

        pDiv.innerHTML = data.partitions.map(p => {
          const isDegraded = p.isr.length < 3;
          return `
            <div class="part ${isDegraded ? 'degraded' : ''}">
              <div style="display:flex;justify-content:space-between;margin-bottom:4px;">
                <strong>Partition ${p.partition}</strong>
                <span style="color:#38bdf8;font-weight:700;">Leader: ${p.leader}</span>
              </div>
              <div style="color:${isDegraded ? '#fbbf24' : '#4ade80'};">
                ISR: [${p.isr.join(', ')}] <span style="color:#64748b;">/ [${p.replicas.join(', ')}]</span>
              </div>
            </div>
          `;
        }).join('');
      } catch (e) {
        console.error(e);
      }
    }

    function drawLine(ctx, values, min, max, color, w, h) {
      if (values.length < 2) return;
      ctx.strokeStyle = color; ctx.lineWidth = 2; ctx.beginPath();
      values.forEach((v, i) => {
        const x = (i / (values.length - 1)) * (w - 20) + 10;
        const y = h - 12 - ((v - min) / (max - min || 1)) * (h - 24);
        i === 0 ? ctx.moveTo(x, y) : ctx.lineTo(x, y);
      });
      ctx.stroke();
    }

    async function loadHistory(fromBeginning) {
      const limit = document.getElementById('limit').value;
      document.getElementById('status').textContent = 'Querying Kafka partitions...';
      const res = await fetch(`/api/history?limit=${limit}&from_beginning=${fromBeginning}`);
      const data = await res.json();
      document.getElementById('status').textContent = `Retained on Disk: ${data.total_retained} msgs | Viewing: ${data.fetched} msgs`;
      const grid = document.getElementById('grid');
      grid.innerHTML = '';
      for (const [dev, pts] of Object.entries(data.devices)) {
        const card = document.createElement('div');
        card.className = 'card';
        const first = pts[0]?.seq ?? '-';
        const last = pts[pts.length - 1]?.seq ?? '-';
        const part = pts[0]?.partition ?? '-';
        card.innerHTML = `<strong>${dev}</strong> <span style="float:right;color:#38bdf8">Partition ${part}</span>
          <div class="meta">Showing ${pts.length} historical points (Seq #${first} &rarr; #${last})</div>
          <canvas id="c-${dev}" width="400" height="120"></canvas>`;
        grid.appendChild(card);
        const ctx = document.getElementById('c-' + dev).getContext('2d');
        drawLine(ctx, pts.map(p => p.temp_c), -15, 5, '#38bdf8', 400, 120);
        drawLine(ctx, pts.map(p => p.rsrp_dbm), -105, -65, '#fb7185', 400, 120);
      }
    }

    refreshCluster();
    setInterval(refreshCluster, 2000);
    loadHistory(false);
  </script>
</body>
</html>"""
