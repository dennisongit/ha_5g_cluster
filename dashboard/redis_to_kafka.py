import time
from redis.cluster import RedisCluster
from kafka import KafkaProducer

KAFKA_BROKERS = ["10.97.0.235:9092", "10.97.0.102:9092", "10.97.0.79:9092"]
TOPIC = "iot.5g.telemetry"
DEVICES = [f"sensor-ottawa-0{i}" for i in range(1, 7)]

rc = RedisCluster(host="10.97.0.67", port=7000, decode_responses=True)
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKERS,
    acks="all",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: v.encode("utf-8"),
)

# Start at "0-0" so existing Redis stream history is backfilled into Kafka, then tail live
streams = {f"iot:5g:telemetry:{dev}": "0-0" for dev in DEVICES}
print(f"Streaming Redis Cluster -> Kafka ({KAFKA_BROKERS}) topic '{TOPIC}'...", flush=True)

while True:
    try:
        sent_any = False
        for stream_key, last_id in list(streams.items()):
            events = rc.xread({stream_key: last_id}, count=100)
            if events:
                dev_id = stream_key.split(":")[-1]
                for _, messages in events:
                    for msg_id, fields in messages:
                        streams[stream_key] = msg_id
                        payload = fields.get("payload", "{}")
                        producer.send(TOPIC, key=dev_id, value=payload)
                        sent_any = True
        if sent_any:
            producer.flush()
        else:
            time.sleep(0.5)
    except Exception as e:
        print(f"Bridge error: {e}", flush=True)
        time.sleep(2)
