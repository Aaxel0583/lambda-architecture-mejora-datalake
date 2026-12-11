# 04. Batch Layer y Master Dataset (Data Lake)

Este documento describe la **Batch Layer** (Capa por Lotes): el pilar de la Arquitectura Lambda encargado de custodiar la verdad inmutable y calcular resúmenes estadísticos completos y precisos.

---

## 1. El Concepto de Master Dataset e Inmutabilidad

En la arquitectura Lambda, los datos crudos que ingresan al sistema representan hechos históricos comprobables que ocurrieron en un instante de tiempo. Por definición, **un hecho histórico no se puede modificar ni borrar; solo se puede registrar**.

### Propiedades del Master Dataset:
1. **Inmutabilidad Absoluta:** Los archivos nunca se abren en modo de sobrescritura (`'w'`), sino exclusivamente en modo de adición (*Append-Only*, `'a'`).
2. **Formato JSON Lines (`.jsonl`):** Cada evento es un objeto JSON autónomo separado por un salto de línea (`\n`). Si una línea se corrompe por una caída súbita de energía, las millones de líneas anteriores y posteriores permanecen legibles e intactas.
3. **Resiliencia ante Cambios de Lógica de Negocio:** Si en 6 meses los cardiólogos deciden calcular la "Varianza del Intervalo RR", no es necesario haber guardado esa métrica en tiempo real: simplemente se ejecuta un script sobre el Data Lake histórico y se recalculan todos los meses pasados.

---

## 2. Ingesta Persistente al Data Lake (`streaming/raw_to_datalake.py`)

El script de ingesta es un consumidor de Kafka diseñado con tolerancia total a fallos:

```python
# En streaming/raw_to_datalake.py
consumer = KafkaConsumer(
    TOPIC_INPUT,
    bootstrap_servers=[KAFKA_BROKER],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',  # <--- CRÍTICO: Nunca pierde eventos
    enable_auto_commit=False,      # El offset se confirma DESPUÉS de escribir el lote
    group_id=GROUP_ID,             # 'datalake-group' por defecto (DATALAKE_GROUP_ID)
    max_poll_records=BATCH_SIZE,
)
```

### ¿Por qué `auto_offset_reset='earliest'`?
A diferencia de la Speed Layer (que solo atiende el presente con `'latest'`), la Batch Ingest debe garantizar que ningún latido transmitido por los sensores se quede sin archivar. Si el script de Data Lake se detiene por mantenimiento o fallas de red durante 3 horas, al reiniciar **descarga todos los mensajes pendientes desde el último offset confirmado** y los escribe en la partición del día en que ocurrieron.

### Particionado Cronológico Diario:
El Data Lake organiza el almacenamiento en particiones jerárquicas por fecha:

```text
data/
└── datalake/
    ├── 2026-09-04/
    │   └── raw_ecg.jsonl
    ├── 2026-09-07/
    │   └── raw_ecg.jsonl
    └── 2026-09-08/
        └── raw_ecg.jsonl
```

- La carpeta se elige con la **fecha del evento** (`timestamp` que pone el sensor), no con la hora en que el ingestor recibe el mensaje. Una lectura de las 23:59:59 que llega después de la medianoche, o un rezago que se procesa al día siguiente, queda en el día al que pertenece.
- Si una lectura no trae un `timestamp` ISO válido, se guarda en la carpeta de la fecha de recepción y se contabiliza como respaldo (no se descarta).
- Esto permite al procesador por lotes leer exactamente los días solicitados sin escanear el almacenamiento completo (*partition pruning*), y que el resumen de cada día tenga todas sus muestras.

### Micro-lotes y confirmación después de escribir (at-least-once)

| Variable de entorno | Valor por defecto | Uso |
| :--- | :--- | :--- |
| `DATALAKE_PATH` | `data/datalake` | Raíz del lago (la misma que lee `batch_daily_processor.py`) |
| `DATALAKE_GROUP_ID` | `datalake-group` | Grupo de consumidores de Kafka |
| `DATALAKE_BATCH_SIZE` | `500` | Lecturas por micro-lote |
| `DATALAKE_FLUSH_INTERVAL_S` | `1.0` | Tiempo máximo que una lectura espera en memoria |

1. `consumer.poll()` entrega hasta `DATALAKE_BATCH_SIZE` mensajes.
2. Se agrupan por partición y se escriben con un solo `open` por archivo, seguido de `flush` y `fsync`.
3. Solo después se llama a `consumer.commit()`. Si el proceso muere antes, Kafka vuelve a entregar ese lote: no se pierde ninguna lectura y, como máximo, se repite un micro-lote.
4. Con `Ctrl+C` o `SIGTERM` (como hace `main_launcher.py` al detener el módulo) se escribe y confirma lo pendiente antes de salir.

Pruebas: `python -m pytest tests -v` (sin Kafka). Con la infraestructura activa: `tools/reproducir_evento_tardio.py`, `tools/prueba_caidas.sh` y `tools/medir_ingesta.sh`.

---

## 3. Procesamiento Masivo con Pandas (`batch/batch_daily_processor.py`)

El procesador por lotes representa el *Heavy Lifting* analítico. Se encarga de procesar millones de registros sin las restricciones de latencia de la Speed Layer.

### Algoritmo de Agregación:

```mermaid
flowchart LR
    A["raw_ecg.jsonl\n(Millones de líneas)"] --> B["Carga en Memoria\n(DataFrame Pandas)"]
    B --> C["Group By\npatient_id"]
    C --> D["Agregaciones Estadísticas:\n• count(ecg_value) -> Total Muestras\n• mean(ecg_value) -> Media ECG\n• max(ecg_value) -> Pico Máximo\n• min(ecg_value) -> Pico Mínimo"]
    D --> E["Persistencia en Postgres\n(vitals_daily_batch)"]

    style A fill:#1e293b,stroke:#38bdf8,stroke-width:2px,color:#fff
    style B fill:#2e1065,stroke:#a855f7,stroke-width:2px,color:#fff
    style C fill:#0f172a,stroke:#f59e0b,stroke-width:2px,color:#fff
    style D fill:#064e3b,stroke:#10b981,stroke-width:2px,color:#fff
    style E fill:#831843,stroke:#ec4899,stroke-width:2px,color:#fff
```

### Código de Agregación con Pandas:
```python
# 1. Agrupación por paciente y cálculo de métricas
resumen = df.groupby('patient_id').agg(
    total_muestras=('ecg_value', 'count'),
    promedio_ecg=('ecg_value', 'mean'),
    max_ecg=('ecg_value', 'max'),
    min_ecg=('ecg_value', 'min')
).reset_index()
```

### Tabla de Destino en PostgreSQL (`vitals_daily_batch`):
```sql
CREATE TABLE IF NOT EXISTS vitals_daily_batch (
    fecha DATE,
    patient_id VARCHAR(50),
    total_muestras INT,
    promedio_ecg FLOAT,
    max_ecg FLOAT,
    min_ecg FLOAT,
    PRIMARY KEY (fecha, patient_id)
);
```

> [!NOTE]
> La clave primaria compuesta `(fecha, patient_id)` asegura que el proceso batch sea **idempotente**: si el proceso se ejecuta dos veces en el mismo día, un `ON CONFLICT (fecha, patient_id) DO UPDATE` actualiza los valores sin duplicar filas.

---

## 4. Orquestación Automatizada (`batch/scheduler.py`)

En un hospital real, el procesamiento por lotes se ejecuta una vez al día (usualmente a la medianoche, mediante herramientas como Apache Airflow, cron jobs o Celery) cuando los servidores tienen menor carga de red.

Para propósitos de demostración interactiva y pruebas de la arquitectura, `batch/scheduler.py` ejecuta un bucle continuo configurable (por defecto cada 60 segundos):

```python
INTERVALO_SEGUNDOS = 60

def iniciar_scheduler():
    while True:
        ejecutar_batch_processor()
        time.sleep(INTERVALO_SEGUNDOS)
```

- Cada ciclo procesa el Data Lake del día actual, calcula las nuevas muestras acumuladas y actualiza la tabla `vitals_daily_batch`.
- Así, tanto Grafana como la API REST siempre tienen disponible el resumen histórico más reciente.
