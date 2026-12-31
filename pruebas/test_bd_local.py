"""
Consultas reales contra las copias locales de las bases de datos.

DATASTEWARD, SGS y SISC usan las copias *_PRUEBAS; CONEXION usa Conexion_Analisis, que
pertenece a otro proyecto y aquí es de solo lectura. Todo ocurre en una sola transacción
que termina en rollback: las copias no cambian. Si no están en localhost, se omiten.
"""

import re
from datetime import date

import pandas as pd
import pyodbc
import pytest

import config
from controlador.controlador_gestion_archivo_cmdm import ControladorGestionArchivoCmdm
from modelo.consultas_sql import ConsultasSql
from modelo.procesar_archivo import ProcesarArchivo
from pruebas.datos import fila_cmdm, fila_email
from servicios.consulta_correos_destinatarios import ConsultaCorreosDestinatarios
from servicios.consultar_ruta_ftp import ConsultarRutaFtp

conectar_real = pyodbc.connect
# Producción usa el driver antiguo {SQL Server}, que no logra conectar con el SQL Server local.
CADENA_LOCAL = (
    "DRIVER={ODBC Driver 17 for SQL Server};SERVER=localhost;"
    "DATABASE=DATASTEWARD_PRUEBAS;Trusted_Connection=yes"
)


COPIAS = {
    "DATASTEWARD": "DATASTEWARD_PRUEBAS",
    "SGS": "SGS_PRUEBAS",
    "SISC": "SISC_PRUEBAS",
    "CONEXION": "Conexion_Analisis",
}


def redirigir(sql):
    """Cambia los nombres de las bases de producción por los de las copias locales."""
    es_consulta = sql.lstrip().upper().startswith("SELECT")
    if not es_consulta and re.search(r"\b(SGS|SISC|CONEXION)\b\]?\.", sql, re.I):
        raise AssertionError("Solo se puede escribir en DATASTEWARD")
    return re.sub(
        r"\[?\b(DATASTEWARD|SGS|SISC|CONEXION)\b\]?(?=\.)",
        lambda m: COPIAS[m.group(1).upper()],
        sql,
        flags=re.I,
    )


class CursorLocal:
    def __init__(self, cursor):
        self._cursor = cursor

    def execute(self, sql, *args):
        return self._cursor.execute(redirigir(sql), *args)

    def executemany(self, sql, *args):
        return self._cursor.executemany(redirigir(sql), *args)

    def __getattr__(self, nombre):
        return getattr(self._cursor, nombre)


class ConexionLocal:
    """
    Simula una conexión independiente dentro de la única transacción de la prueba.

    Usa un punto de guardado: cerrar sin commit o hacer rollback deshace solo lo que se
    escribió desde esta conexión, igual que ocurriría con una conexión real.
    """

    _contador = 0

    def __init__(self, conexion):
        ConexionLocal._contador += 1
        self._punto = f"punto_{ConexionLocal._contador}"
        self._conexion = conexion
        self._pendiente = True
        self.timeout = 0
        conexion.execute(f"SAVE TRANSACTION {self._punto}")

    def cursor(self):
        return CursorLocal(self._conexion.cursor())

    def commit(self):
        self._pendiente = False

    def rollback(self):
        if self._pendiente:
            self._conexion.execute(f"ROLLBACK TRANSACTION {self._punto}")

    def close(self):
        self.rollback()
        self._pendiente = False


@pytest.fixture
def bd(monkeypatch):
    try:
        conexion = conectar_real(CADENA_LOCAL, timeout=5, autocommit=False)
    except pyodbc.Error as ex:
        pytest.skip(f"Copia local no disponible: {ex}")
    conexion.timeout = 40
    # La primera lectura abre la transacción que necesitan los puntos de guardado
    conexion.execute("SELECT TOP 1 vin FROM dbo.reporte_dda").fetchall()
    monkeypatch.setattr(pyodbc, "connect", lambda *a, **k: ConexionLocal(conexion))
    try:
        yield conexion.cursor()
    finally:
        conexion.rollback()
        conexion.close()


@pytest.fixture
def obj(bd):
    procesar = ProcesarArchivo()
    assert procesar.fn_abrir_transaccion()["exito"]
    return procesar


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


def test_ciclo_delta(bd, obj):
    """Un VIN pendiente se guarda, aparece al entregarse y no vuelve tras marcarlo."""
    vin = "PRUEBA_DELTA_1"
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


def test_publicos_entregados(bd, obj):
    vin = "PRUEBA_PUB_1"
    assert obj.fn_insertar_data_delta_cmdm(df_cmdm(fila_cmdm(vin, tipo="VU")))["exito"]
    entregar(bd, vin)
    r = obj.fn_consultar_data_servicio_publico()
    assert r["exito"], r
    assert vin in r["data"]["SDI_VHCL.VIN"].tolist()


def test_consulta_con_mas_de_2100_vines(bd, obj):
    bd.execute(
        "SELECT DISTINCT TOP 2101 vin FROM DATASTEWARD_PRUEBAS.dbo.reporte_dda "
        "WHERE vin IS NOT NULL"
    )
    vines = [f[0] for f in bd.fetchall()]
    assert len(vines) == 2101
    r = obj.consultar_reporte_dda(vines)
    assert r["exito"], r
    assert set(r["data"]) == set(vines)


def test_reenvios_responde(obj):
    r = obj.fn_consultar_reenvios(config.COLUMNA_ARCHIVO_CMDM)
    assert r["exito"], r


def test_historial_guarda_null_y_cambio_ho(bd, obj):
    vines = ["PRUEBA_H_1", "PRUEBA_H_2"]
    df = pd.DataFrame(
        [
            fila_email(vines[0], "") + ("No", "No"),
            fila_email(vines[1], date(2026, 12, 1)) + ("Si", "Si"),
        ]
    )
    df = df.rename(columns={5: "SDI_VHCL.VIN", 17: "Fecha de entrega DDA"})
    r = obj.fn_insertar_data_historial_email(df)
    assert r["exito"], r
    bd.execute(
        "SELECT Vin, CONVERT(VARCHAR(10), FechaEntregaDDA, 120), CambioDDA "
        "FROM DATASTEWARD_PRUEBAS.dbo.historial_email WHERE Vin LIKE 'PRUEBA[_]H[_]%' ORDER BY Vin"
    )
    assert [tuple(f) for f in bd.fetchall()] == [
        (vines[0], None, "No"),
        (vines[1], "2026-12-01", "Si"),
    ]


def test_info_email_con_sgs_y_sisc(bd, obj):
    bd.execute(
        "SELECT TOP 5 VEH.NumVin FROM SGS_PRUEBAS.dbo.VEH_Vehiculos VEH "
        "JOIN SISC_PRUEBAS.dbo.GEN_CLIENTES CLI "
        "ON VEH.NumIdeCli = CLI.NUMIDECLI AND VEH.CODTIPIDE = CLI.CodTipIde "
        "WHERE VEH.NumVin <> '' ORDER BY VEH.FecEntVeh DESC"
    )
    vines = {f[0] for f in bd.fetchall()}
    assert vines
    r = obj.fn_consul_info_email(list(vines))
    assert r["exito"], r
    assert set(r["data"]["SDI_VHCL.VIN"]) == vines


def test_ruta_ftp_y_destinatarios(bd):
    assert ConsultarRutaFtp.fn_consultar_ruta_ftp()["exito"]
    correos = ConsultaCorreosDestinatarios.fn_consulta_correos()
    assert correos["exito"] and correos["data"]


@pytest.fixture
def archivo_de_prueba(bd):
    """CMDM con un VIN real entregado, uno sin entregar y otro que esperaba en delta."""
    bd.execute(
        "SELECT TOP 1 VEH.NumVin FROM SGS_PRUEBAS.dbo.VEH_Vehiculos VEH "
        "JOIN SISC_PRUEBAS.dbo.GEN_CLIENTES CLI "
        "ON VEH.NumIdeCli = CLI.NUMIDECLI AND VEH.CODTIPIDE = CLI.CodTipIde "
        "JOIN dbo.reporte_dda DDA ON DDA.vin = VEH.NumVin "
        "ORDER BY DDA.fecha_entrega DESC"
    )
    entregado = bd.fetchone()[0]
    previo = ProcesarArchivo()
    assert previo.fn_abrir_transaccion()["exito"]
    r = previo.fn_insertar_data_delta_cmdm(df_cmdm(fila_cmdm("PRUEBA_ESPERA")))
    assert r["exito"], r
    assert previo.fn_confirmar_cambios()["exito"]
    entregar(bd, "PRUEBA_ESPERA")
    df_cmdm(fila_cmdm(entregado), fila_cmdm("PRUEBA_NUEVO")).drop(
        columns=["ESTADO"]
    ).to_csv(config.RUTA_GUARDAR_ARCHIVO, sep=";", index=False)
    return entregado


def estado_bd(cursor, entregado):
    """(filas del VIN nuevo en delta, estado del VIN que esperaba, filas de historial)"""

    def valor(sql, *args):
        return cursor.execute(sql, *args).fetchone()[0]

    delta = "FROM dbo.delta_cmdm_file WHERE SDI_VHCL_VIN = ?"
    return (
        valor(f"SELECT COUNT(*) {delta}", "PRUEBA_NUEVO"),
        int(valor(f"SELECT estado {delta}", "PRUEBA_ESPERA")),
        valor("SELECT COUNT(*) FROM dbo.historial_email WHERE Vin = ?", entregado),
    )


def test_pipeline_real_confirma(bd, archivo_de_prueba):
    historial = estado_bd(bd, archivo_de_prueba)[2]
    ctl = ControladorGestionArchivoCmdm()
    assert ctl.fn_gestion_archivo()["error"] is False, open(config.RUTA_LOG).read()
    assert ctl.fn_confirmar_cambios() is True
    ctl.fn_revertir_cambios()  # main() siempre la llama: no debe deshacer lo confirmado

    nuevo, espera, historial_final = estado_bd(bd, archivo_de_prueba)
    assert (nuevo, espera) == (1, 1)
    assert historial_final > historial
    salida = pd.read_csv(config.RUTA_GUARDAR_ARCHIVO, sep=";")["SDI_VHCL.VIN"].tolist()
    assert {archivo_de_prueba, "PRUEBA_ESPERA"} <= set(salida)
    assert "PRUEBA_NUEVO" not in salida


def test_pipeline_real_revierte_si_falla_la_carga(bd, archivo_de_prueba):
    antes = estado_bd(bd, archivo_de_prueba)
    ctl = ControladorGestionArchivoCmdm()
    assert ctl.fn_gestion_archivo()["error"] is False
    assert estado_bd(bd, archivo_de_prueba) != antes  # pendiente, sin confirmar
    ctl.fn_revertir_cambios()
    assert estado_bd(bd, archivo_de_prueba) == antes


def test_pipeline_real_revierte_si_falla_un_paso(bd, archivo_de_prueba, monkeypatch):
    """Reproduce el fallo del 2026-12-01: el error llega después de marcar estado=1."""
    antes = estado_bd(bd, archivo_de_prueba)
    monkeypatch.setattr(
        ConsultasSql,
        "fn_consulta_info_vin_email",
        lambda *_: {"exito": False, "error": "8003 simulado"},
    )
    assert ControladorGestionArchivoCmdm().fn_gestion_archivo()["error"] is True
    assert estado_bd(bd, archivo_de_prueba) == antes
