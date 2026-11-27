"""Create the topic and publish the generated payments to Kafka.   python producer/produce.py [bootstrap] [topic]"""
import sys, time
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from generate import generate

bootstrap = sys.argv[1] if len(sys.argv) > 1 else "localhost:9092"
topic = sys.argv[2] if len(sys.argv) > 2 else "payments.v1"

admin = AdminClient({"bootstrap.servers": bootstrap})
for _ in range(60):                                         # wait for the broker
    try:
        admin.list_topics(timeout=3); break
    except Exception:
        time.sleep(2)
else:
    sys.exit("Kafka is not reachable at " + bootstrap)
for t, f in admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)]).items():
    try: f.result()
    except Exception as e: print("topic:", e)               # already exists is fine

msgs, expected = generate()
p = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True})
for key, text in msgs:
    p.produce(topic, key=key, value=text)
    p.poll(0)
p.flush(30)
print(f"published {len(msgs)} messages to {topic}; seeded: {expected}")
