"""Симулятор IoT-датчиков.

Шлёт в Kafka-топик JSON-события и намеренно портит поток так, как это бывает в жизни:
  * дубли        (DUP_PROB)  - то же событие с тем же event_id отправляется повторно;
  * неупорядоченные (OOO_PROB) - event_time на 1-20 секунд раньше текущего момента;
  * поздние      (LATE_PROB) - event_time на 5-15 минут раньше (позже watermark в live-джобе).

Раз в 30 секунд печатает счётчики: по ним потом сверяется содержимое Iceberg-таблицы
(уникальных id должно быть ровно sent_unique, а не sent_total).
"""
import json
import os
import random
import time
import uuid

from confluent_kafka import Producer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "iot.events")
RATE = float(os.environ.get("RATE_PER_SEC", "10"))
DUP_PROB = float(os.environ.get("DUP_PROB", "0.10"))
OOO_PROB = float(os.environ.get("OOO_PROB", "0.10"))
LATE_PROB = float(os.environ.get("LATE_PROB", "0.05"))
MAX_EVENTS = int(os.environ.get("MAX_EVENTS", "0"))  # 0 = бесконечно

DEVICES = [f"sensor-{i:02d}" for i in range(1, 6)]

producer = Producer(
    {
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,  # нет дублей/потерь на стороне продюсера при ретраях
        "acks": "all",
        "linger.ms": 20,
    }
)

stats = {"sent_unique": 0, "sent_dup": 0, "ooo": 0, "late": 0}


def send(event: dict) -> None:
    producer.produce(TOPIC, key=event["device_id"], value=json.dumps(event))
    producer.poll(0)


def make_event() -> dict:
    now_ms = int(time.time() * 1000)
    r = random.random()
    if r < LATE_PROB:
        shift = random.randint(5 * 60, 15 * 60)
        stats["late"] += 1
    elif r < LATE_PROB + OOO_PROB:
        shift = random.randint(1, 20)
        stats["ooo"] += 1
    else:
        shift = 0
    return {
        "event_id": str(uuid.uuid4()),
        "run_id": os.environ.get("RUN_ID", "demo"),
        "device_id": random.choice(DEVICES),
        "metric": "temperature",
        "value": round(random.gauss(22.0, 3.0), 2),
        "event_ts_ms": now_ms - shift * 1000,
    }


def main() -> None:
    print(f"producer start: topic={TOPIC} rate={RATE}/s dup={DUP_PROB} ooo={OOO_PROB} late={LATE_PROB}", flush=True)
    last_report = time.time()
    interval = 1.0 / RATE
    while True:
        ev = make_event()
        send(ev)
        stats["sent_unique"] += 1
        if random.random() < DUP_PROB:
            send(ev)  # тот же event_id
            stats["sent_dup"] += 1

        if time.time() - last_report >= 30:
            producer.flush()
            print(
                f"[stats] sent_unique={stats['sent_unique']} sent_dup={stats['sent_dup']} "
                f"sent_total={stats['sent_unique'] + stats['sent_dup']} ooo={stats['ooo']} late={stats['late']}",
                flush=True,
            )
            last_report = time.time()

        if MAX_EVENTS and stats["sent_unique"] >= MAX_EVENTS:
            producer.flush()
            print(f"[done] {stats}", flush=True)
            return
        time.sleep(interval)


if __name__ == "__main__":
    main()
