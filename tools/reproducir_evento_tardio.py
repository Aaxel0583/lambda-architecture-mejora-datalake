"""
Reproduce el escenario de eventos tardíos en el Data Lake.

Publica en Kafka N lecturas cuyo 'timestamp' (hora del evento, medida por el
sensor) pertenece a una fecha anterior, como ocurre cuando un sensor guarda
lecturas durante una desconexión y las reenvía al reconectarse, o cuando el
ingestor se reinicia con mensajes pendientes después de la medianoche.

Uso:
    python tools/reproducir_evento_tardio.py --fecha 2026-12-10 --n 500 --paciente PACIENTE-REPRO
"""
import argparse
import json
import os
from datetime import datetime, timedelta

from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fecha", required=True, help="Fecha del evento (YYYY-MM-DD)")
    parser.add_argument("--n", type=int, default=500)
    parser.add_argument("--paciente", default="PACIENTE-REPRO")
    args = parser.parse_args()

    broker = os.getenv("KAFKA_BROKER", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC_RAW", "ecg_raw")
    producer = KafkaProducer(
        bootstrap_servers=[broker],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    # Las lecturas empiezan 5 segundos antes de la medianoche del día indicado
    inicio = datetime.fromisoformat(args.fecha) + timedelta(days=1, seconds=-5)
    for i in range(args.n):
        ts = inicio + timedelta(milliseconds=10 * i)
        producer.send(topic, {"patient_id": args.paciente, "ecg_value": -0.3, "timestamp": ts.isoformat()})
    producer.flush()
    print(f"Publicadas {args.n} lecturas de {args.paciente}: {inicio.isoformat()} -> {ts.isoformat()}")


if __name__ == "__main__":
    main()
