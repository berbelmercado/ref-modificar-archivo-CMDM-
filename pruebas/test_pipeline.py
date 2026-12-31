"""Pipeline completo y main() con la base de datos, el FTP y el correo simulados."""

import pandas as pd
import pytest

import config
import main
from controlador.controlador_gestion_archivo_cmdm import ControladorGestionArchivoCmdm
from modelo.consultas_sql import ConsultasSql
from pruebas.datos import fila_cmdm, fila_email


class BdSimulada:
    """Respuestas y registro de escrituras de ConsultasSql."""

    def __init__(self):
        self.entregados, self.delta, self.reenvios, self.publicos = [], [], [], []
        self.insertados, self.actualizados, self.historial = [], [], None
        self.falla_email = False
        self.transacciones = []


@pytest.fixture
def bd(monkeypatch):
    b = BdSimulada()

    def ok(data=None):
        return {"exito": True, "data": data, "error": None}

    def insertar_delta(_, df):
        b.insertados += df["SDI_VHCL.VIN"].tolist()
        return ok()

    def actualizar(_, vines):
        b.actualizados += vines
        return ok()

    def info_email(_, vines):
        if b.falla_email:
            return {"exito": False, "error": "fallo simulado"}
        return ok([fila_email(v) for v in dict.fromkeys(vines)])

    def historial(_, df):
        b.historial = df.copy()
        return ok()

    simulados = {
        "conectar_db_conexion": lambda _: (True, None),
        "desconectar": lambda _: None,
        "confirmar": lambda _: (b.transacciones.append("commit"), ok())[1],
        "revertir": lambda _: (b.transacciones.append("rollback"), ok())[1],
        "fn_consulta_estado_dda": lambda _, l: ok([(v,) for v in l if v in b.entregados]),
        "fn_insertar_vin_delta_cmdm": insertar_delta,
        "fn_validar_vin_cmdm_dda": lambda _: ok([tuple(f.values()) for f in b.delta]),
        "fn_actu_estado_cmdm": actualizar,
        "fn_consultar_fechas_vin": lambda _, l: ok(
            [(v, "01/12/2026", "01/12/2026 12:00:00") for v in dict.fromkeys(l)]
        ),
        "fn_validar_vin_dda_publicos": lambda _: ok([(v,) for v in b.publicos]),
        "fn_reenvio_vin_cmdm": lambda _: ok([tuple(f.values()) for f in b.reenvios]),
        "fn_consulta_info_vin_email": info_email,
        "fn_insertar_data_email_final": historial,
    }
    for nombre, funcion in simulados.items():
        monkeypatch.setattr(ConsultasSql, nombre, funcion)
    return b


def escribir_cmdm(*filas):
    pd.DataFrame(filas).drop(columns=["ESTADO"]).to_csv(
        config.RUTA_GUARDAR_ARCHIVO, sep=";", index=False
    )


def leer_cmdm():
    return pd.read_csv(config.RUTA_GUARDAR_ARCHIVO, sep=";").set_index("SDI_VHCL.VIN")


def ejecutar_pipeline():
    return ControladorGestionArchivoCmdm().fn_gestion_archivo()


def test_flujo_completo(bd, tmp_path):
    escribir_cmdm(
        fila_cmdm("ENTREGADO"), fila_cmdm("PENDIENTE"), fila_cmdm("PUBLICO", tipo="VU")
    )
    bd.entregados = ["ENTREGADO", "PUBLICO"]
    bd.delta = [fila_cmdm("DELTA")]

    assert ejecutar_pipeline()["error"] is False

    salida = leer_cmdm()
    assert sorted(salida.index) == ["DELTA", "ENTREGADO"]
    assert "ESTADO" not in salida.columns
    assert set(salida["SDI_VHCL.DLVRY_DT"]) == {"01/12/2026"}
    assert bd.insertados == ["PENDIENTE"]
    assert bd.actualizados == ["DELTA"]
    assert len(list(tmp_path.glob("backup_*"))) == 1
    assert bd.transacciones == []  # Confirmar le corresponde a main(), tras la carga al FTP


def test_cambio_ho_marca_solo_los_vin_modificados(bd, tmp_path):
    """El correo y el historial deben decir "Si" en los VINs cuyo acuerdo pasó a Y."""
    escribir_cmdm(fila_cmdm("CAMBIA"), fila_cmdm("IGUAL", encuesta="Y"))
    bd.entregados = ["CAMBIA", "IGUAL"]

    assert ejecutar_pipeline()["error"] is False

    esperado = {"CAMBIA": "Si", "IGUAL": "No"}
    excel = pd.read_excel(tmp_path / "correo.xlsx")
    assert dict(zip(excel["Vin"], excel["Cambio HO"])) == esperado
    assert dict(zip(bd.historial["SDI_VHCL.VIN"], bd.historial["Cambio HO"])) == esperado


def test_archivo_vacio_usa_solo_la_bd(bd):
    open(config.RUTA_GUARDAR_ARCHIVO, "w").close()
    bd.delta = [fila_cmdm("DELTA")]
    assert ejecutar_pipeline()["error"] is False
    assert list(leer_cmdm().index) == ["DELTA"]


def test_historial_recibe_null_sin_fecha_dda(bd):
    escribir_cmdm(fila_cmdm("A"))
    bd.entregados = ["A"]
    assert ejecutar_pipeline()["error"] is False
    assert bd.historial["Fecha de entrega DDA"].tolist() == [None]


def test_reenvio_viaja_sin_fecha_dda_ni_estado(bd):
    """Es intencional: el reenvío fuerza el viaje de datos aunque no haya entrega en DDA."""
    bd.reenvios = [fila_cmdm("REENVIO", **{"SDI_VHCL.DLVRY_DT": "original"})]
    assert ejecutar_pipeline()["error"] is False
    assert leer_cmdm().loc["REENVIO", "SDI_VHCL.DLVRY_DT"] == "original"
    assert bd.actualizados == []


def test_fallo_en_un_paso_detiene_el_pipeline(bd):
    escribir_cmdm(fila_cmdm("A"))
    original = open(config.RUTA_GUARDAR_ARCHIVO).read()
    bd.falla_email = True
    assert ejecutar_pipeline()["error"] is True
    assert bd.historial is None
    assert bd.transacciones == ["rollback"]
    assert open(config.RUTA_GUARDAR_ARCHIVO).read() == original
    assert "fallo simulado" in open(config.RUTA_LOG).read()


def test_interbloqueo_en_info_email_se_reintenta(bd, monkeypatch):
    escribir_cmdm(fila_cmdm("A"))
    bd.entregados = ["A"]
    respuestas = [
        {"exito": False, "error": "(1205) deadlock"},
        {"exito": True, "data": [fila_email("A")]},
    ]
    monkeypatch.setattr("modelo.procesar_archivo.sleep", lambda _: None)
    monkeypatch.setattr(
        ConsultasSql, "fn_consulta_info_vin_email", lambda *_: respuestas.pop(0)
    )
    assert ejecutar_pipeline()["error"] is False
    assert respuestas == [] and bd.transacciones == []


@pytest.mark.parametrize(
    "falla, esperado",
    [
        (None, "descargar procesar eliminar cargar confirmar revertir correo_ok"),
        ("descargar", "descargar correo_error"),
        ("procesar", "descargar procesar correo_error"),
        ("eliminar", "descargar procesar eliminar revertir correo_error"),
        ("cargar", "descargar procesar eliminar cargar revertir correo_error"),
        ("confirmar", "descargar procesar eliminar cargar confirmar revertir correo_error"),
    ],
)
def test_main_orden_y_errores(monkeypatch, falla, esperado):
    assert ejecutar_main(monkeypatch, falla) == esperado.split()


def test_main_revierte_si_la_carga_lanza_una_excepcion(monkeypatch):
    llamadas = ejecutar_main(monkeypatch, "cargar", excepcion=True)
    assert llamadas == "descargar procesar eliminar cargar revertir correo_error".split()


def ejecutar_main(monkeypatch, falla, excepcion=False):
    llamadas = []

    def paso(clase, metodo, nombre, resultado=True):
        def simulado(_):
            llamadas.append(nombre)
            if excepcion and nombre == falla:
                raise RuntimeError("fallo inesperado")
            return resultado

        monkeypatch.setattr(clase, metodo, simulado)

    archivo = main.ControladorGestionArchivoCmdm
    correos = main.ControladorGestionCorreos
    for nombre in ("descargar", "eliminar", "cargar"):
        paso(main.GestionFTP, f"fn_{nombre}_archivo_ftp", nombre, nombre != falla)
    paso(archivo, "fn_gestion_archivo", "procesar", {"error": falla == "procesar"})
    paso(archivo, "fn_confirmar_cambios", "confirmar", falla != "confirmar")
    paso(archivo, "fn_revertir_cambios", "revertir")
    paso(correos, "fn_correo_modificaciones", "correo_ok")
    paso(correos, "fn_correo_error", "correo_error")
    main.ejecutar()
    return llamadas
