"""
=========================================================
INGESTOR AL DATA LAKE (MASTER DATASET)
=========================================================
Este módulo asegura la persistencia inmutable de los datos crudos.

- Implementa la política 'earliest' para evitar la pérdida de datos.
- Garantiza que el Master Dataset sea íntegro, permitiendo reprocesar
  el historial completo si la lógica de negocio cambia.

Mejora (particionado por tiempo del evento y confirmación tras escribir):
- La partición diaria se calcula con el 'timestamp' de cada lectura (hora en
  que el sensor la midió), no con la hora en que el ingestor la recibe.
  Así, una lectura tardía (reintento del sensor, ingestor reiniciado después
  de la medianoche, rezago en Kafka) queda en el día al que pertenece y la
  Capa Batch calcula el resumen de ese día con todas sus muestras.
- Las lecturas se agrupan en micro-lotes. Cada lote se escribe con un solo
  'open' por partición, se fuerza a disco y solo entonces se confirma el
  offset en Kafka (commit manual). Si el proceso se cae antes de confirmar,
  Kafka vuelve a entregar ese lote: ninguna lectura se pierde (at-least-once).
"""

import json
import os
import signal
import time
from collections import defaultdict
from datetime import datetime

from dotenv import load_dotenv

# Cargar variables de entorno
load_dotenv()

# --- CONFIGURACIÓN EXTERNALIZADA ---
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_INPUT = os.getenv("KAFKA_TOPIC_RAW", "ecg_raw")
# Misma variable que usa batch/batch_daily_processor.py para leer el lago
DATALAKE_BASE = os.getenv("DATALAKE_PATH", "data/datalake")
GROUP_ID = os.getenv("DATALAKE_GROUP_ID", "datalake-group")
# Tamaño máximo del micro-lote y tiempo máximo que una lectura espera en memoria
BATCH_SIZE = int(os.getenv("DATALAKE_BATCH_SIZE", "500"))
FLUSH_INTERVAL_S = float(os.getenv("DATALAKE_FLUSH_INTERVAL_S", "1.0"))
FILE_NAME = "raw_ecg.jsonl"


def partition_date(record, fallback_date):
    """
    Devuelve la fecha (YYYY-MM-DD) de la partición a la que pertenece la lectura.

    Usa el 'timestamp' del evento. Si falta o no es una fecha ISO válida,
    usa 'fallback_date' (la fecha de recepción) para no descartar la lectura.
    Retorna (fecha, usó_respaldo).
    """
    ts = record.get("timestamp") if isinstance(record, dict) else None
    if isinstance(ts, str):
        try:
            return datetime.fromisoformat(ts).strftime("%Y-%m-%d"), False
        except ValueError:
            pass
    return fallback_date, True


class DataLakeWriter:
    """Acumula lecturas por partición y las escribe en bloque (append-only)."""

    def __init__(self, base_path=DATALAKE_BASE, batch_size=BATCH_SIZE,
                 flush_interval_s=FLUSH_INTERVAL_S, clock=time.monotonic, fsync=True):
        self.base_path = base_path
        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_s
        self.clock = clock
        self.fsync = fsync
        self.buffer = defaultdict(list)
        self.pending = 0
        self.fallbacks = 0
        self.written = 0
        self.last_flush = clock()

    def add(self, record, received_date=None):
        if received_date is None:
            received_date = datetime.now().strftime("%Y-%m-%d")
        day, used_fallback = partition_date(record, received_date)
        if used_fallback:
            self.fallbacks += 1
        self.buffer[day].append(json.dumps(record))
        self.pending += 1

    def should_flush(self):
        if self.pending == 0:
            return False
        if self.pending >= self.batch_size:
            return True
        return (self.clock() - self.last_flush) >= self.flush_interval_s

    def flush(self):
        """Escribe todo lo pendiente. Lanza la excepción si falla la escritura."""
        if self.pending == 0:
            self.last_flush = self.clock()
            return {}
        counts = {}
        for day, lines in self.buffer.items():
            day_folder = os.path.join(self.base_path, day)
            os.makedirs(day_folder, exist_ok=True)
            file_path = os.path.join(day_folder, FILE_NAME)
            with open(file_path, "a", encoding="utf-8") as f:
                f.write("\n".join(lines) + "\n")
                f.flush()
                if self.fsync:
                    os.fsync(f.fileno())
            counts[day] = len(lines)
        self.written += self.pending
        self.buffer = defaultdict(list)
        self.pending = 0
        self.last_flush = self.clock()
        return counts


def process_batch(consumer, writer, messages):
    """
    Agrega un conjunto de mensajes al escritor y, si corresponde, escribe y
    confirma el offset. El commit siempre ocurre DESPUÉS de escribir en disco.
    Retorna el número de lecturas escritas en esta llamada.
    """
    for message in messages:
        writer.add(message.value)
    if writer.should_flush():
        pending = writer.pending
        writer.flush()          # si falla, no se llega al commit
        consumer.commit()       # confirma solo lo que ya está en disco
        return pending
    return 0


def build_consumer():
    from kafka import KafkaConsumer
    return KafkaConsumer(
        TOPIC_INPUT,
        bootstrap_servers=[KAFKA_BROKER],
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",   # no perder datos si el consumidor estuvo detenido
        enable_auto_commit=False,       # el offset se confirma después de escribir el lote
        group_id=GROUP_ID,              # identificador para recordar el progreso
        max_poll_records=BATCH_SIZE,
    )


def _stop_on_sigterm(signum, frame):
    # main_launcher.py detiene los procesos con terminate() (SIGTERM en Linux/macOS).
    # Se trata igual que Ctrl+C para escribir y confirmar el lote pendiente.
    raise KeyboardInterrupt


def run_datalake_ingestion():
    print(f"[DATA LAKE] Iniciando ingesta persistente desde {KAFKA_BROKER}...")
    signal.signal(signal.SIGTERM, _stop_on_sigterm)

    try:
        consumer = build_consumer()
    except Exception as e:
        print(f"Error conectando a Kafka: {e}")
        return

    writer = DataLakeWriter()
    print(f"Guardando datos en el Master Dataset ({DATALAKE_BASE}) "
          f"| lote={BATCH_SIZE} | intervalo={FLUSH_INTERVAL_S}s | partición por fecha del evento")

    report_every = 10_000
    next_report = report_every
    try:
        while True:
            polled = consumer.poll(timeout_ms=200, max_records=BATCH_SIZE)
            messages = [m for batch in polled.values() for m in batch]
            process_batch(consumer, writer, messages)
            if writer.written >= next_report:
                print(f"[DATA LAKE] {writer.written} lecturas escritas y confirmadas "
                      f"({writer.fallbacks} sin timestamp válido)")
                next_report += report_every
    except KeyboardInterrupt:
        print("\n[DATA LAKE] Deteniendo ingesta...")
    finally:
        # Escribe lo pendiente y confirma antes de salir
        try:
            if writer.pending:
                writer.flush()
                consumer.commit()
        finally:
            consumer.close()
            print(f"[DATA LAKE] Total escrito: {writer.written} lecturas.")


if __name__ == "__main__":
    run_datalake_ingestion()
