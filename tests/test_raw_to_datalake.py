"""
Pruebas de la mejora al ingestor del Data Lake (streaming/raw_to_datalake.py).

No requieren Kafka: se usa un consumidor simulado que registra los commits.
Ejecutar desde la raíz del proyecto:  python -m pytest tests -v
"""
import json
import os
import sys
from types import SimpleNamespace

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "streaming"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "batch"))

import raw_to_datalake as rtd  # noqa: E402


class FakeConsumer:
    def __init__(self):
        self.commits = 0

    def commit(self):
        self.commits += 1


class FakeClock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def msg(ts, patient="PACIENTE-100", value=-0.3):
    record = {"patient_id": patient, "ecg_value": value}
    if ts is not None:
        record["timestamp"] = ts
    return SimpleNamespace(value=record)


def read_partition(base, day):
    path = os.path.join(base, day, rtd.FILE_NAME)
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f]


# --- Particionado por fecha del evento ---------------------------------------

def test_particion_usa_fecha_del_evento():
    assert rtd.partition_date({"timestamp": "2026-12-10T23:59:59.990000"}, "2026-12-11") == ("2026-12-10", False)


def test_particion_respaldo_si_falta_timestamp():
    assert rtd.partition_date({"patient_id": "X"}, "2026-12-11") == ("2026-12-11", True)


@pytest.mark.parametrize("ts", ["", "no-es-fecha", "2026-13-45T00:00:00", 12345, None])
def test_particion_respaldo_si_timestamp_invalido(ts):
    assert rtd.partition_date({"timestamp": ts}, "2026-12-11") == ("2026-12-11", True)


def test_lecturas_que_cruzan_medianoche_quedan_en_su_dia(tmp_path):
    w = rtd.DataLakeWriter(base_path=str(tmp_path), batch_size=10, fsync=False)
    for ts in ["2026-12-10T23:59:59.980000", "2026-12-10T23:59:59.990000",
               "2026-12-11T00:00:00", "2026-12-11T00:00:00.010000"]:
        w.add(msg(ts).value, received_date="2026-12-11")
    counts = w.flush()
    assert counts == {"2026-12-10": 2, "2026-12-11": 2}
    assert len(read_partition(tmp_path, "2026-12-10")) == 2
    assert len(read_partition(tmp_path, "2026-12-11")) == 2


def test_rezago_de_un_dia_no_contamina_el_dia_actual(tmp_path):
    """El ingestor estuvo detenido y procesa hoy lecturas de ayer."""
    w = rtd.DataLakeWriter(base_path=str(tmp_path), batch_size=1000, fsync=False)
    for i in range(300):
        w.add(msg(f"2026-12-10T10:00:{i % 60:02d}").value, received_date="2026-12-11")
    w.flush()
    assert len(read_partition(tmp_path, "2026-12-10")) == 300
    assert read_partition(tmp_path, "2026-12-11") == []


def test_se_conserva_el_contenido_y_el_orden(tmp_path):
    w = rtd.DataLakeWriter(base_path=str(tmp_path), batch_size=100, fsync=False)
    originales = [msg(f"2026-12-11T08:00:00.{i:06d}", value=i / 100).value for i in range(50)]
    for r in originales:
        w.add(r)
    w.flush()
    assert read_partition(tmp_path, "2026-12-11") == originales


def test_append_only_no_sobrescribe(tmp_path):
    w = rtd.DataLakeWriter(base_path=str(tmp_path), batch_size=5, fsync=False)
    for _ in range(2):
        for i in range(5):
            w.add(msg("2026-12-11T09:00:00").value)
        w.flush()
    assert len(read_partition(tmp_path, "2026-12-11")) == 10


# --- Micro-lotes y commit después de escribir ----------------------------------

def test_no_hace_commit_antes_de_llenar_el_lote(tmp_path):
    clock = FakeClock()
    w = rtd.DataLakeWriter(base_path=str(tmp_path), batch_size=5, flush_interval_s=10, clock=clock, fsync=False)
    c = FakeConsumer()
    escritas = rtd.process_batch(c, w, [msg("2026-12-11T09:00:00") for _ in range(4)])
    assert escritas == 0 and c.commits == 0
    assert read_partition(tmp_path, "2026-12-11") == []


def test_flush_y_commit_al_llenar_el_lote(tmp_path):
    w = rtd.DataLakeWriter(base_path=str(tmp_path), batch_size=5, flush_interval_s=10, clock=FakeClock(), fsync=False)
    c = FakeConsumer()
    escritas = rtd.process_batch(c, w, [msg("2026-12-11T09:00:00") for _ in range(5)])
    assert escritas == 5 and c.commits == 1
    assert len(read_partition(tmp_path, "2026-12-11")) == 5


def test_flush_por_tiempo_con_poco_trafico(tmp_path):
    clock = FakeClock()
    w = rtd.DataLakeWriter(base_path=str(tmp_path), batch_size=500, flush_interval_s=1.0, clock=clock, fsync=False)
    c = FakeConsumer()
    rtd.process_batch(c, w, [msg("2026-12-11T09:00:00")])
    assert c.commits == 0
    clock.t = 1.2                       # pasa el intervalo y el poll llega vacío
    escritas = rtd.process_batch(c, w, [])
    assert escritas == 1 and c.commits == 1


def test_sin_pendientes_no_hace_commit(tmp_path):
    clock = FakeClock()
    w = rtd.DataLakeWriter(base_path=str(tmp_path), batch_size=5, flush_interval_s=1.0, clock=clock, fsync=False)
    c = FakeConsumer()
    clock.t = 5
    assert rtd.process_batch(c, w, []) == 0 and c.commits == 0


def test_si_falla_la_escritura_no_se_confirma_el_offset(tmp_path):
    bloqueo = tmp_path / "lago"
    bloqueo.write_text("esto es un archivo, no un directorio")   # makedirs fallará
    w = rtd.DataLakeWriter(base_path=str(bloqueo), batch_size=2, fsync=False)
    c = FakeConsumer()
    with pytest.raises(OSError):
        rtd.process_batch(c, w, [msg("2026-12-11T09:00:00") for _ in range(2)])
    assert c.commits == 0              # Kafka volverá a entregar el lote
    assert w.pending == 2              # las lecturas siguen en memoria


def test_cuenta_lecturas_sin_timestamp(tmp_path):
    w = rtd.DataLakeWriter(base_path=str(tmp_path), batch_size=10, fsync=False)
    w.add(msg(None).value, received_date="2026-12-11")
    w.add(msg("basura").value, received_date="2026-12-11")
    w.add(msg("2026-12-11T00:00:01").value, received_date="2026-12-11")
    w.flush()
    assert w.fallbacks == 2 and w.written == 3


# --- Integración con la Capa Batch --------------------------------------------

def test_batch_lee_la_particion_del_evento(tmp_path, monkeypatch):
    """La Capa Batch encuentra las lecturas tardías en el día correcto."""
    import batch_daily_processor as bdp

    w = rtd.DataLakeWriter(base_path=str(tmp_path), batch_size=1000, fsync=False)
    for i in range(500):
        w.add(msg(f"2026-12-10T23:59:5{i % 10}").value, received_date="2026-12-11")
    w.flush()

    capturado = {}

    class FakeCursor:
        def execute(self, sql, params=None):
            if params:
                capturado[params[1]] = params[2]

    class FakeConn:
        def cursor(self):
            return FakeCursor()

        def commit(self):
            pass

        def close(self):
            pass

    monkeypatch.setattr(bdp, "DATALAKE_BASE", str(tmp_path))
    monkeypatch.setattr(bdp.psycopg2, "connect", lambda **kw: FakeConn())
    bdp.run_batch_processor("2026-12-10")
    assert capturado == {"PACIENTE-100": 500}


def test_sigterm_se_trata_como_ctrl_c():
    with pytest.raises(KeyboardInterrupt):
        rtd._stop_on_sigterm(15, None)
