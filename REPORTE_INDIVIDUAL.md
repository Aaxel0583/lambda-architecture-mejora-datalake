# Reporte individual: Mejora a la arquitectura Lambda (Medical IoT)

| Dato | Valor |
| :--- | :--- |
| Estudiante | Axel Alexis Pérez Trejo |
| Matrícula | 20201090 |
| Materia | Arquitectura de Software, 6.º D |
| Equipo de proyecto | Live Station |
| Repositorio base | https://github.com/jrruiz68/lambda-architecture (commit `a2ca335`) |
| Repositorio de la mejora | https://github.com/Aaxel0583/lambda-architecture-mejora-datalake |
| Rama | `mejora/datalake-event-time` |
| Componente modificado | Ingesta al Data Lake (`streaming/raw_to_datalake.py`), entrada de la Batch Layer |

## 1. Aportación personal

Modifiqué el ingestor que guarda el flujo crudo de Kafka en el Data Lake (Master Dataset), que es la única entrada de la Batch Layer. El cambio resuelve dos fallas que encontré y reproduje:

1. **Las lecturas se guardaban en el día equivocado.** La carpeta del día se calculaba con la hora en que el ingestor recibía el mensaje (`datetime.now()`), no con la hora en que el sensor tomó la lectura. Las lecturas tardías quedaban en el día siguiente y el resumen diario de la Batch Layer salía incompleto para un día y inflado para el otro.
2. **Después de una caída se duplicaban miles de lecturas.** El consumidor usaba `enable_auto_commit=True`, que confirma el offset cada 5 segundos en segundo plano, sin relación con lo que ya está en disco. Al reiniciar después de una caída, Kafka volvía a entregar todo lo no confirmado y el archivo crecía con duplicados que la Batch Layer contaba como muestras reales.

Además fijé tres versiones de dependencias que impedían entrenar el modelo en una instalación nueva (sección 7).

### Commits

| Commit | Descripción |
| :--- | :--- |
| `1ca15e1` | Script para reproducir lecturas tardías (`tools/reproducir_evento_tardio.py`) |
| `be8aad4` | Partición por fecha del evento, micro-lotes, `fsync` y commit manual de offsets |
| `25e4249` | 19 pruebas unitarias, prueba de caídas y medición de rendimiento |
| `c50dc68` | Versiones fijas de pandas, mlflow y sqlalchemy |
| `2998ac4` | Documentación de la Batch Layer y variables nuevas en `.env.example` |

El commit final de la entrega aparece al final de este documento.

## 2. Puesta en marcha

**Entorno:** Linux, Docker 29.9.3 con Docker Compose v5.7.1, Python 3.12.3 en entorno virtual. Infraestructura con `docker compose up -d`: Zookeeper y Kafka (confluentinc 7.4.0), PostgreSQL 15 y Grafana 10.0.0. MLflow 2.22.5 en el puerto 5001. El arranque completo (incidencias y soluciones) está en mi reporte de levantamiento.

**Punto de partida:** rama `main` del repositorio base, commit `a2ca335` ("Correcion en Readme"). Cambios previos que debía conservar: la optimización de la Speed Layer y la sincronización de telemetría (`49cac82`), el script de limpieza `clean_project.py` (`7088288`), la configuración externalizada en `.env`, MLflow en el puerto 5001 y el uso de `kafka-python-ng`. La mejora no modifica ninguno de esos archivos ni comportamientos (solo se quitaron emojis de mensajes y textos).

**Componente a modificar:** `streaming/raw_to_datalake.py`. Es el consumidor del grupo `datalake-group` que lee el tópico `ecg_raw` desde `earliest` y escribe `data/datalake/AAAA-MM-DD/raw_ecg.jsonl`. `batch/batch_daily_processor.py` lee ese archivo para calcular `vitals_daily_batch`, y la API la sirve en `/batch` y `/unified/{patient_id}`.

**Resultado del arranque:** todo el flujo quedó operativo. El sensor transmitió unas 100 lecturas por segundo, el Data Lake las guardó con un rezago de 38 a 264 mensajes, la Speed Layer registró 47 anomalías y la API devolvió la vista unificada de `PACIENTE-100` con datos de ambas capas.

## 3. Diagnóstico

### 3.1 Lecturas tardías en el día equivocado

**Cómo se reproduce:** con el sistema original corriendo publiqué 1,000 lecturas de `PACIENTE-REPRO` con timestamps desde `2026-12-10T23:59:55` hasta `2026-12-11T00:00:04.99`. Simulan lo que pasa cuando un sensor guarda lecturas durante una desconexión y las reenvía, o cuando el ingestor se reinicia después de la medianoche con mensajes pendientes.

```bash
python tools/reproducir_evento_tardio.py --fecha 2026-12-10 --n 1000 --paciente PACIENTE-REPRO
```

![Reproducción con el código original](docs/evidencias_mejora/m01_reproduccion_original.png)

**Observado:** las 1,000 lecturas quedaron en `2026-12-11/raw_ecg.jsonl`, aunque 500 son del 10 de diciembre. La Batch Layer respondió *"No hay datos en el Data Lake para la fecha 2026-12-10"* y el 11 de diciembre sumó 1,000 muestras de `PACIENTE-REPRO` en lugar de 500.

**Causa en el código** (versión original, líneas 46 a 51):

```python
for message in consumer:
    data = message.value
    today_str = datetime.now().strftime('%Y-%m-%d')   # hora de RECEPCIÓN
    day_folder = os.path.join(DATALAKE_BASE, today_str)
```

El mensaje ya trae `data["timestamp"]`, la hora del evento puesta por `sensor_simulador.py`, pero no se usa para particionar. La documentación del repositorio (`docs/04_batch_layer_y_datalake.md`) dice que al reiniciar el ingestor los mensajes pendientes se escriben *"en el archivo correspondiente"*, y el código no lo cumple.

**Efecto en el flujo y en los usuarios:** el Master Dataset debe ser la "verdad absoluta" que permite recalcular cualquier día. Con esta falla, `vitals_daily_batch` reporta menos muestras en el día en que ocurrieron las lecturas y más en el siguiente, y `/unified/{patient_id}` le muestra al médico una tendencia histórica alterada. El problema crece justo cuando más importa: después de una caída del ingestor o de la red, porque todo el rezago termina en el día del reinicio.

### 3.2 Duplicados después de una caída

**Cómo se reproduce:** publiqué 30,000 lecturas en un tópico de prueba (`ecg_crash`) y maté el ingestor tres veces con `kill -9` mientras escribía. Luego lo dejé terminar. El script `tools/prueba_caidas.sh` repite la prueba.

**Observado con el original:** 52,442 líneas en disco para 30,000 lecturas únicas, es decir 22,442 duplicados (75 % extra). En otra corrida fueron 24,276.

**Causa:** con `enable_auto_commit=True`, kafka-python confirma offsets cada 5 segundos (`auto_commit_interval_ms=5000`). El commit no está ligado a la escritura en disco: lo ya escrito pero no confirmado se vuelve a recibir y se vuelve a escribir. Además, cada lectura abría y cerraba el archivo (100 `open()` por segundo por paciente) sin forzarla a disco.

**Efecto:** `batch_daily_processor.py` cuenta cada línea como una muestra, así que `total_muestras` y `promedio_ecg` se distorsionan después de cada caída.

## 4. Solución propuesta e implementada

| Causa | Cambio | Responsabilidad afectada |
| :--- | :--- | :--- |
| Partición con `datetime.now()` | `partition_date()` usa `timestamp` del evento. Si falta o es inválido, usa la fecha de recepción y lo cuenta en `fallbacks` (no se descarta). | Contrato de partición del Master Dataset, que lee la Batch Layer |
| Commit sin relación con la escritura | `enable_auto_commit=False`. `process_batch()` escribe el micro-lote y solo después llama `consumer.commit()`. | Interfaz entre el ingestor y Kafka (offsets del grupo `datalake-group`) |
| Un `open()` por mensaje y sin `fsync` | `DataLakeWriter` agrupa por partición, escribe con un `open` por archivo, `flush` y `os.fsync` | Escritura append-only del Data Lake |
| Al detenerse se perdía lo que estaba en memoria | `Ctrl+C` y `SIGTERM` (lo que envía `main_launcher.py` con `terminate()`) escriben y confirman lo pendiente | Ciclo de vida del proceso |
| Ruta y grupo fijos en el código | `DATALAKE_PATH` (la misma variable que ya leía la Batch Layer), `DATALAKE_GROUP_ID`, `DATALAKE_BATCH_SIZE`, `DATALAKE_FLUSH_INTERVAL_S` | Configuración (`.env.example`) |

Fragmento central:

```python
def process_batch(consumer, writer, messages):
    for message in messages:
        writer.add(message.value)          # partición por fecha del evento
    if writer.should_flush():              # 500 lecturas o 1 segundo
        pending = writer.pending
        writer.flush()                     # open por partición + flush + fsync
        consumer.commit()                  # confirma solo lo que ya está en disco
        return pending
    return 0
```

**Interfaces que no cambian:** formato de cada línea JSONL, nombre y estructura de carpetas, tópico, `group_id` por defecto y la forma de ejecutar el script. `batch_daily_processor.py`, la Speed Layer, la API y Grafana no requieren cambios.

**Por qué esta opción y sus límites:**

- Se eligió *at-least-once* (escribir y luego confirmar) en lugar de *exactly-once*. Exactly-once necesitaría transacciones de Kafka o una clave de deduplicación en el lago. Para el Master Dataset es preferible repetir una lectura que perderla. Las repeticiones quedan acotadas a un micro-lote (máximo 500 lecturas, unos 5 segundos de un paciente) y pueden eliminarse en la Batch Layer con `drop_duplicates(['patient_id','timestamp'])`. Dejé ese paso fuera del alcance para no cambiar la lógica de agregación.
- Particionar por evento confía en el reloj del sensor. Un sensor con la hora mal configurada escribirá en una carpeta incorrecta. El cambio no lo corrige, pero lo deja visible porque la partición coincide con el dato.
- Un evento muy tardío llega después de que la Batch Layer ya procesó ese día. Hoy el scheduler solo recalcula el día actual. Para incorporarlo habría que reprocesar los días que recibieron escrituras tardías (pendiente).
- Si `SIGTERM` llega en Windows, `terminate()` no se puede atrapar. Ahí se aplica la garantía de at-least-once: el lote no confirmado se recibe otra vez al reiniciar.

## 5. Validación

### 5.1 Pruebas unitarias (simuladas, sin Kafka)

`python -m pytest tests -v`: **19 de 19 pasan.** Usan un consumidor simulado que registra los commits y un reloj controlado. Cubren: partición por evento, cruce de medianoche, rezago de un día, timestamp ausente o inválido, conservación de contenido y orden, append-only, flush por tamaño y por tiempo, que no haya commit si la escritura falla, `SIGTERM`, e integración con `batch_daily_processor.run_batch_processor()` (con PostgreSQL simulado) para comprobar que el día 10 recibe sus 500 lecturas.

![Pruebas unitarias](docs/evidencias_mejora/m02_pytest.png)

### 5.2 Pruebas con Kafka real

| Prueba | Esperado | Original (observado) | Mejora (observado) |
| :--- | :--- | :--- | :--- |
| 1,000 lecturas de 23:59:55 a 00:00:05 (`ecg_raw`) | 500 en el día 10 y 500 en el 11 | 1,000 en el día 11. Batch del día 10: "No hay datos" | 500 en el día 10 y 500 en el 11. Batch del día 10: 500 muestras en `vitals_daily_batch` |
| 30,000 lecturas con 3 `kill -9` y reinicio (`ecg_crash`) | 30,000 únicas, 0 perdidas, duplicados mínimos | 52,442 líneas, 22,442 duplicadas | 30,000 líneas, 0 perdidas, 0 duplicadas (en otra corrida: 500, un micro-lote) |
| Detener con `SIGTERM` a mitad del flujo | Lo pendiente queda escrito y confirmado | No aplica (sin manejo) | 30,000 escritas, LAG 0 en el grupo |
| Releer 49,000 lecturas desde el inicio | Que el `fsync` por lote no vuelva más lenta la ingesta | 4.49 s, unas 10,900 lecturas/s | 4.09 s, unas 12,000 lecturas/s |

![Prueba de caídas](docs/evidencias_mejora/m03_caidas_kill9.png)

![Apagado ordenado y rendimiento](docs/evidencias_mejora/m04_sigterm_y_rendimiento.png)

**Integración con el sistema en ejecución:** sustituí el ingestor original por el mejorado con el mismo `datalake-group`, con sensor, Speed Layer, API y scheduler activos. Continuó desde el último offset confirmado. Las 500 lecturas tardías de `PACIENTE-REPRO2` quedaron en `2026-12-10`, la Batch Layer de ese día las guardó en `vitals_daily_batch` y el rezago del grupo bajó a 38 mensajes.

![Integración con el sistema](docs/evidencias_mejora/m05_integracion_mejora.png)

### 5.3 Qué fue real, qué fue simulado y qué queda pendiente

- **Real:** Kafka, PostgreSQL y el resto del sistema activos. Reproducción de la falla, prueba de caídas con `kill -9`, apagado con `SIGTERM`, medición de rendimiento e integración con la Batch Layer y `vitals_daily_batch`.
- **Simulado:** las lecturas tardías y las del tópico `ecg_crash` se generaron con `tools/reproducir_evento_tardio.py`, no con un sensor desconectado de verdad. Las pruebas unitarias usan un consumidor y una base de datos simulados.
- **Pendiente:** probar en Windows (allí `terminate()` no se puede atrapar), recalcular automáticamente los días que reciben escrituras tardías, deduplicar en la Batch Layer y una corrida de varios días seguidos.
- **Interpretación del rendimiento:** la diferencia (alrededor de 10 %) cabe en la variación entre corridas porque el costo lo domina Kafka. Lo que sí muestra la medición es que agregar `fsync` por lote no hizo más lenta la ingesta.

## 6. Cómo revisar el cambio

```bash
git clone https://github.com/Aaxel0583/lambda-architecture-mejora-datalake.git
cd lambda-architecture-mejora-datalake
git log --oneline a2ca335..HEAD
git diff a2ca335 -- streaming/raw_to_datalake.py
pip install -r requirements.txt -r requirements-dev.txt
python -m pytest tests -v
```

Con la infraestructura activa: `python tools/reproducir_evento_tardio.py --fecha 2026-12-10`, `./tools/prueba_caidas.sh` y `./tools/medir_ingesta.sh 49000`.

## 7. Hallazgo adicional: dependencias

En una instalación nueva, `pip install -r requirements.txt` instaló pandas 3.1.2, mlflow 3.18.1 y SQLAlchemy 2.1.10, y el modelo no se pudo entrenar:

- `wfdb 4.1.2` falla al importar con pandas 3 (`TypeError ... ArrowStringArray`). Solución: `pandas>=2.0.0,<3`.
- mlflow 3.x guarda los modelos de sklearn con *skops* y rechaza `sklearn.tree._tree.Tree` del Isolation Forest (`MlflowException ... untrusted types`). Solución: `mlflow>=2.10.0,<3`.
- mlflow 2.x no arranca con SQLAlchemy 2.1 (`ImportError: FallbackAsyncAdaptedQueuePool`). Solución: `sqlalchemy>=2.0,<2.1`.

Quedó en el commit `c50dc68`.

## 8. Vistas de la arquitectura (versión final)

Las tres vistas describen el sistema con la mejora aplicada. Los elementos que cambiaron están marcados con **(mejora)**.

### 8.1 Vista estática (componentes y relaciones)

```mermaid
flowchart LR
    S["sensor_simulador.py<br/>Fuente de datos"] -->|"JSON patient_id, ecg_value, timestamp"| K[("Kafka<br/>tópico ecg_raw")]
    K -->|"grupo datalake-group<br/>earliest, commit manual (mejora)"| DL["raw_to_datalake.py<br/>Ingestor del Data Lake (mejora)"]
    DL -->|"append por fecha del evento (mejora)"| L[("Data Lake<br/>data/datalake/AAAA-MM-DD/raw_ecg.jsonl")]
    K -->|"latest"| SP["anomaly_detector.py<br/>Speed Layer"]
    M[("MLflow<br/>model_ecg")] -->|"carga el modelo"| SP
    T["train_model.py"] -->|"registra el modelo"| M
    SC["scheduler.py"] -->|"cada 60 s"| B["batch_daily_processor.py<br/>Batch Layer"]
    B -->|"lee DATALAKE_PATH"| L
    B -->|"vitals_daily_batch"| PG[("PostgreSQL")]
    SP -->|"cardiac_anomalies"| PG
    PG --> API["query_api.py<br/>Serving Layer FastAPI"]
    PG --> G["Grafana"]
```

![Vista estática](docs/vistas/vista_estatica.png)

| Elemento | Responsabilidad | ¿Cambió? |
| :--- | :--- | :--- |
| `raw_to_datalake.py` | Guardar el flujo crudo sin perder lecturas, en la partición del día del evento | Sí: `partition_date`, `DataLakeWriter`, `process_batch`, commit manual, `SIGTERM` |
| Data Lake | Master Dataset inmutable (append-only) | Mismo formato y estructura. Cambia la regla para elegir la carpeta |
| `batch_daily_processor.py`, Speed Layer, API, Grafana | Sin cambios de responsabilidad ni de interfaz | No (solo textos sin emojis) |

### 8.2 Vista física (dónde se ejecuta)

```mermaid
flowchart TB
    subgraph Host["Equipo anfitrión (Linux, Python 3.12 en venv)"]
        P1["sensor_simulador.py"]
        P2["raw_to_datalake.py (mejora)"]
        P3["anomaly_detector.py"]
        P4["scheduler.py + batch_daily_processor.py"]
        P5["query_api.py :8000"]
        P6["MLflow server :5001<br/>batch/mlflow.db + batch/mlruns"]
        FS[("Disco local<br/>data/datalake con fsync por lote")]
    end
    subgraph Docker["Docker Compose"]
        ZK["zookeeper"]
        KF["kafka :9092"]
        PGc["postgres:15 :5432"]
        GF["grafana :3000"]
    end
    P1 --> KF
    KF --> P2
    KF --> P3
    P2 --> FS
    P4 --> FS
    P3 --> PGc
    P4 --> PGc
    P5 --> PGc
    GF --> PGc
    P3 --> P6
    ZK --- KF
```

![Vista física](docs/vistas/vista_fisica.png)

El ingestor y la Batch Layer deben compartir el mismo disco porque se comunican a través de `DATALAKE_PATH`. La mejora agrega `fsync` por micro-lote en ese disco antes de confirmar el offset en Kafka.

### 8.3 Vista dinámica (escenario: lectura tardía y caída del ingestor)

```mermaid
sequenceDiagram
    participant S as Sensor
    participant K as Kafka (ecg_raw)
    participant I as raw_to_datalake.py (mejora)
    participant L as Data Lake
    participant B as Batch Layer
    participant P as PostgreSQL
    S->>K: lecturas con timestamp 2026-12-10T23:59:55 ... 00:00:04
    I->>K: poll(max_records=500)
    K-->>I: micro-lote
    I->>I: partition_date(timestamp) agrupa 2026-12-10 / 2026-12-11
    I->>L: append + flush + fsync por partición
    I->>K: commit(offset) solo después de escribir
    Note over I,K: Si el proceso muere antes del commit,<br/>Kafka reentrega el mismo lote (at-least-once)
    B->>L: lee 2026-12-10/raw_ecg.jsonl
    B->>P: UPSERT vitals_daily_batch (2026-12-10)
```

![Vista dinámica](docs/vistas/vista_dinamica.png)

### 8.4 Correspondencia con la validación

| Vista | Qué muestra | Evidencia |
| :--- | :--- | :--- |
| Estática | Ingestor con commit manual y partición por evento, mismas interfaces hacia la Batch Layer | Sección 4 y `git diff a2ca335 -- streaming/raw_to_datalake.py` |
| Física | Disco compartido por `DATALAKE_PATH` y `fsync` antes del commit | Prueba de caídas con `kill -9` (sección 5.2) |
| Dinámica | Escenario de lectura tardía y reentrega tras una caída | `m01`, `m03` y `m05` en `docs/evidencias_mejora/` |


---

**Versión entregada:** rama `mejora/datalake-event-time`, commit `175f610` (base `a2ca335`).
