# 11-VM High-Availability 5G IoT Telemetry Cluster

## What This Project Does
This project is a self-healing, telecom-grade **5G Multi-Access Edge Computing (MEC) telemetry pipeline** running across **11 Ubuntu Multipass VMs**. It demonstrates how real-world cellular IoT fleets stream sensor data (temperature and 5G RSRP signal strength from 6 simulated Ottawa sensors) over a degraded 5G wireless link without losing packets or going offline when servers crash.

### End-to-End Data Flow
[6 Ottawa 5G Sensors] --(5G APN: 25ms latency, jitter, packet loss)--> [HAProxy Load Balancer]
                                                                               |
       +-----------------------------------------------------------------------+
       v
[Erlang Edge Gateways (Active-Active)] --> [Erlang Workers (Active/Standby)]
                                                   |
                                                   v
                                     [6-Node Redis Cluster (RAM)]
                                       |                      |
                                       v                      v
                           [Live Dashboard (:8090)]   [Redis-to-Kafka Bridge]
                                                              |
                                                              v
                                                [3-Node Kafka KRaft Cluster (Disk)]
                                                              |
                                                              v
                                              [Historical Replay Dashboard (:8091)]

## Key Engineering Highlights
- **Zero Single Points of Failure:** You can power off any single Edge Gateway, Erlang Worker, Redis Master, or Kafka Broker mid-stream, and the cluster automatically reroutes connections, elects new partition leaders, and continues operating with zero data loss.
- **Realistic 5G Network Conditions:** Uses Linux traffic control (`tc netem`) to inject cellular latency, jitter, and packet drops, paired with local edge buffering (`deque`) so sensors never drop sequence numbers during transient disconnects.
- **Dual-Speed Storage (Hot + Cold):** Uses **Redis Cluster** for sub-millisecond real-time dashboard reads and **Apache Kafka (KRaft mode)** for 30-day durable disk retention and historical offset replay.

## Architecture Overview
- **Tier 1 — 5G Edge Fleet (`vm-iot-01` / `10.97.0.129`):** Simulates 6 concurrent Ottawa IoT sensors (`sensor-ottawa-01..06`) over a traffic-shaped 5G APN (`tc netem` 25ms delay, 10ms jitter, 0.5% loss) with local `deque` offline buffering (`iot5g-sender.service`).
- **Tier 2 — TCP Load Balancer (`Base PC` / `10.97.0.1:9000`):** HAProxy balances connections across both Erlang Edge Gateways with instant dead-session teardown (`on-marked-down shutdown-sessions`).
- **Tier 3 — Distributed Erlang Cluster (`vm-edge-01..02`, `vm-worker-01..02`):** Active-active TCP gateways (`gateway1`, `gateway2`) and self-healing concurrent workers (`worker1`, `worker2`) managed by `systemd` (`iot5g-edge`, `iot5g-worker`).
- **Tier 4 — Cross-VM Redis Cluster (`vm-redis-01..03`):** 6-node in-memory cluster (3 Masters on `:7000`, 3 cross-VM Replicas on `:7001`) with `cluster-require-full-coverage no` and AOF persistence (`iot5g-redis@7000`, `iot5g-redis@7001`).
- **Tier 5 — Durable Event Streaming (`vm-kafka-01..03`):** 3-node Apache Kafka 4.4.0 KRaft cluster (`10.97.0.235`, `10.97.0.102`, `10.97.0.79`) with 6 partitions, `replication.factor=3`, `min.insync.replicas=2`, and 30-day disk retention (`iot5g-kafka.service`), fed via `redis_to_kafka.py`.
- **Observability — Dual Web GUIs:**
  - **Live Operational Dashboard (`http://127.0.0.1:8090`):** FastAPI + HTML5 Canvas monitoring all VMs and 6 real-time Redis Streams (`dashboard/app.py`).
  - **Historical Replay & Quorum Dashboard (`http://127.0.0.1:8091`):** FastAPI + HTML5 Canvas monitoring Kafka broker quorum health, partition leadership, and historical offset replay (`dashboard/kafka_app.py`).

## VM Inventory (`10.97.0.x`)
| VM Name | IP Address | Role |
| :--- | :--- | :--- |
| `vm-iot-01` | `10.97.0.129` | 5G IoT Fleet Simulator (`iot5g-sender`) |
| `vm-edge-01` | `10.97.0.204` | Erlang Edge Gateway 1 (`iot5g-edge`) |
| `vm-edge-02` | `10.97.0.31` | Erlang Edge Gateway 2 (`iot5g-edge`) |
| `vm-worker-01` | `10.97.0.74` | Erlang Redis Worker 1 (`iot5g-worker`) |
| `vm-worker-02` | `10.97.0.220` | Erlang Redis Worker 2 (`iot5g-worker`) |
| `vm-redis-01` | `10.97.0.67` | Redis Cluster Master/Replica (`:7000`, `:7001`) |
| `vm-redis-02` | `10.97.0.229` | Redis Cluster Master/Replica (`:7000`, `:7001`) |
| `vm-redis-03` | `10.97.0.71` | Redis Cluster Master/Replica (`:7000`, `:7001`) |
| `vm-kafka-01` | `10.97.0.235` | Kafka KRaft Broker/Controller 1 (`iot5g-kafka`) |
| `vm-kafka-02` | `10.97.0.102` | Kafka KRaft Broker/Controller 2 (`iot5g-kafka`) |
| `vm-kafka-03` | `10.97.0.79` | Kafka KRaft Broker/Controller 3 (`iot5g-kafka`) |

## How to Power On & View the Dashboards
1. Start all Multipass VMs and HAProxy:
   `multipass start --all && sudo systemctl start haproxy`
2. Start the Live Redis Dashboard (`http://127.0.0.1:8090`):
   `cd /my_stuff/ha_5g_cluster/dashboard && nohup /my_stuff/iot_dashboard/venv/bin/uvicorn app:app --host 0.0.0.0 --port 8090 > gui.log 2>&1 &`
3. Start the Redis-to-Kafka Bridge & Historical Kafka Dashboard (`http://127.0.0.1:8091`):
   `nohup /my_stuff/iot_dashboard/venv/bin/python redis_to_kafka.py > bridge.log 2>&1 &`
   `nohup /my_stuff/iot_dashboard/venv/bin/uvicorn kafka_app:app --host 0.0.0.0 --port 8091 > kafka_gui.log 2>&1 &`

## Useful Operations & Chaos Failover Tests
- **Check all VMs:** `multipass list`
- **Check Redis Cluster health:** `redis-cli -h 10.97.0.67 -p 7000 CLUSTER NODES`
- **Check Kafka Quorum & Partitions:** `multipass exec vm-kafka-01 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server 10.97.0.235:9092,10.97.0.102:9092,10.97.0.79:9092 --describe --topic iot.5g.telemetry`
- **Chaos Test (Kill any node mid-stream):**
  - `multipass stop vm-edge-01` (Tests HAProxy + Erlang active-active gateway failover)
  - `multipass stop vm-worker-01` (Tests Erlang worker hot-standby promotion)
  - `multipass stop vm-redis-02` (Tests Redis replica-to-master shard promotion)
  - `multipass stop vm-kafka-01` (Tests Kafka KRaft controller & partition leader election)
- **Recover & Rebalance Redis Master:** `multipass start vm-redis-02 && sleep 4 && redis-cli -h 10.97.0.229 -p 7000 CLUSTER FAILOVER`
- **Recover & Rebalance Kafka Leaders:** `multipass start vm-kafka-01 && sleep 6 && multipass exec vm-kafka-01 -- /opt/kafka/bin/kafka-leader-election.sh --bootstrap-server 10.97.0.235:9092,10.97.0.102:9092,10.97.0.79:9092 --election-type PREFERRED --all-topic-partitions`
