"""Read cumulative end offsets and group lag inside the Locust pod."""
import os
from kafka import KafkaConsumer, TopicPartition

client = KafkaConsumer(bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'],
                       group_id='validator', enable_auto_commit=False)
counts = []
lag = 0
for topic, size in [('autoscale-in', 12), ('autoscale-valid', 12), ('autoscale-dlq', 3)]:
    parts = [TopicPartition(topic, i) for i in range(size)]
    offsets = client.end_offsets(parts)
    counts.append(sum(offsets.values()))
    if topic == 'autoscale-in':
        lag = sum(end - (client.committed(p) or 0) for p, end in offsets.items())
client.close()
print(*counts, lag)
