"""
Consultas reales contra la copia local DATASTEWARD_PRUEBAS.

Todo ocurre en una sola transacción que termina en rollback: la copia no cambia.
Si la copia no está disponible en localhost, estas pruebas se omiten.
SGS y SISC todavía no tienen copia local: fn_consulta_info_vin_email no se prueba aquí.
"""

import re
from datetime import date

import pandas as pd
import pyodbc
import pytest

import config
from modelo.procesar_archivo import ProcesarArchivo
from pruebas.datos import fila_cmdm, fila_email

conectar_real = pyodbc.connect
# Producción usa el driver antiguo {SQL Server}, que no logra conectar con el SQL Server local.
CADENA_LOCAL = (
    "DRIVER={ODBC Driver 17 for SQL Server};SERVER=localhost;"
    "DATABASE=DATASTEWARD_PRUEBAS;Trusted_Connection=yes"
)


def redirigir(sql):
    """Cambia los nombres de las bases de producción por los de las copias locales."""
    if re.search(r"\b(SGS|SISC|CONEXION)\b\]?\.", sql, re.I):
        raise AssertionError("La consulta usa una base sin copia de pruebas")
    return re.sub(r"\[?\bDATASTEWARD\b\]?(?=\.)", "DATASTEWARD_PRUEBAS", sql, flags=re.I)


class CursorLocal:
    def __init__(self, cursor):
        self._cursor = cursor

    def execute(self, sql, *args):
        return self._cursor.execute(redirigir(sql), *args)

    def executemany(self, sql, *args):
        return self._cursor.executemany(redirigir(sql), *args)

    def commit(self):
        """No confirma: la prueba termina en rollback."""

    def __getattr__(self, nombre):
        return getattr(self._cursor, nombre)


class ConexionLocal:
    """Simula conexiones independientes sobre una única transacción."""

    def __init__(self, conexion):
        self._conexion = conexion
        self.timeout = 0

    def cursor(self):
        return CursorLocal(self._conexion.cursor())

    def close(self):
        """La conexión real la cierra el fixture."""


@pytest.fixture
def bd(monkeypatch):
    try:
        conexion = conectar_real(CADENA_LOCAL, timeout=5, autocommit=False)
    except pyodbc.Error as ex:
        pytest.skip(f"Copia local no disponible: {ex}")
    conexion.timeout = 20
    monkeypatch.setattr(pyodbc, "connect", lambda *a, **k: ConexionLocal(conexion))
    try:
        yield conexion.cursor()
    finally:
        conexion.rollback()
        conexion.close()


def df_cmdm(*filas):
    return pd.DataFrame(filas, columns=config.COLUMNA_ARCHIVO_CMDM)


def entregar(cursor, vin):
    cursor.execute(
        "INSERT INTO DATASTEWARD_PRUEBAS.dbo.reporte_dda (vin, fecha_entrega) "
        "VALUES (?, CONVERT(DATE, GETDATE()))",
        vin,
    )


def test_columnas_coinciden_con_la_tabla_delta(bd):
    bd.execute(
        "SELECT COUNT(*) FROM DATASTEWARD_PRUEBAS.sys.columns "
        "WHERE object_id = OBJECT_ID('DATASTEWARD_PRUEBAS.dbo.delta_cmdm_file')"
    )
    assert bd.fetchone()[0] == len(config.COLUMNA_ARCHIVO_CMDM)


def test_ciclo_delta(bd):
    """Un VIN pendiente se guarda, aparece al entregarse y no vuelve tras marcarlo."""
    obj, vin = ProcesarArchivo(), "PRUEBA_DELTA_1"
    columnas = config.COLUMNA_ARCHIVO_CMDM

    def pendientes():
        r = obj.fn_consultar_data_delta_cmdm(columnas)
        assert r["exito"], r
        return r["data"]["SDI_VHCL.VIN"].tolist()

    r = obj.fn_insertar_data_delta_cmdm(df_cmdm(fila_cmdm(vin)))
    assert r["exito"], r
    assert vin not in pendientes()
    entregar(bd, vin)
    assert vin in pendientes()
    assert obj.fn_actualizar_estado_delta([vin])["exito"]
    assert vin not in pendientes()


def test_publicos_entregados(bd):
    obj, vin = ProcesarArchivo(), "PRUEBA_PUB_1"
    assert obj.fn_insertar_data_delta_cmdm(df_cmdm(fila_cmdm(vin, tipo="VU")))["exito"]
    entregar(bd, vin)
    r = obj.fn_consultar_data_servicio_publico()
    assert r["exito"], r
    assert vin in r["data"]["SDI_VHCL.VIN"].tolist()


def test_consulta_con_mas_de_2100_vines(bd):
    bd.execute(
        "SELECT DISTINCT TOP 2101 vin FROM DATASTEWARD_PRUEBAS.dbo.reporte_dda "
        "WHERE vin IS NOT NULL"
    )
    vines = [f[0] for f in bd.fetchall()]
    assert len(vines) == 2101
    r = ProcesarArchivo().consultar_reporte_dda(vines)
    assert r["exito"], r
    assert set(r["data"]) == set(vines)


def test_reenvios_responde(bd):
    r = ProcesarArchivo().fn_consultar_reenvios(config.COLUMNA_ARCHIVO_CMDM)
    assert r["exito"], r


def test_historial_guarda_null_y_cambio_ho(bd):
    vines = ["PRUEBA_H_1", "PRUEBA_H_2"]
    df = pd.DataFrame(
        [
            fila_email(vines[0], "") + ("No", "No"),
            fila_email(vines[1], date(2026, 12, 1)) + ("Si", "Si"),
        ]
    )
    df = df.rename(columns={5: "SDI_VHCL.VIN", 17: "Fecha de entrega DDA"})
    r = ProcesarArchivo().fn_insertar_data_historial_email(df)
    assert r["exito"], r
    bd.execute(
        "SELECT Vin, CONVERT(VARCHAR(10), FechaEntregaDDA, 120), CambioDDA "
        "FROM DATASTEWARD_PRUEBAS.dbo.historial_email WHERE Vin LIKE 'PRUEBA[_]H[_]%' ORDER BY Vin"
    )
    assert [tuple(f) for f in bd.fetchall()] == [
        (vines[0], None, "No"),
        (vines[1], "2026-12-01", "Si"),
    ]
