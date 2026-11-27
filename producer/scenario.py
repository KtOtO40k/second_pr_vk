"""Отправка одной фазы контролируемого теста; подтверждение доставки обязательно."""
import json
import os
import sys
from confluent_kafka import Producer

events = json.loads(sys.argv[1])
errors = []
end_offsets = {}
p = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
              "enable.idempotence": True, "acks": "all"})

def delivered(err, msg):
    if err:
        errors.append(str(err))
    else:
        k = str(msg.partition())
        end_offsets[k] = max(end_offsets.get(k,0), msg.offset()+1)

for event in events:
    # Все фазы одного теста в одной партиции: порядок теста не зависит от планировщика Kafka.
    p.produce(os.environ["KAFKA_TOPIC"], key=event["run_id"],
              value=json.dumps(event), on_delivery=delivered)
    p.poll(0)
remaining = p.flush(30)
if errors or remaining:
    raise RuntimeError({"errors": errors, "remaining": remaining})
print(json.dumps({"delivered": len(events), "end_offsets":end_offsets}))
