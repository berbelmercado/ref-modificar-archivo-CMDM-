"""Reglas de negocio de ProcesarArchivo que no necesitan base de datos."""

import pandas as pd
import pytest

from modelo.procesar_archivo import ProcesarArchivo
from pruebas.datos import ACUERDOS, fila_cmdm


@pytest.fixture
def obj():
    return ProcesarArchivo()


def test_ho_cambia_a_y_en_particular_con_los_cuatro_acuerdos(obj):
    df, modificados = obj.fn_mod_col_ho(pd.DataFrame([fila_cmdm("A")]))
    assert df["SDI_PRTY.SRVY_AGRMNT"].tolist() == ["Y"]
    assert modificados["SDI_VHCL.VIN"].tolist() == ["A"]


@pytest.mark.parametrize("acuerdo", ACUERDOS)
def test_ho_no_cambia_si_falta_un_acuerdo(obj, acuerdo):
    df, modificados = obj.fn_mod_col_ho(pd.DataFrame([fila_cmdm("A", **{acuerdo: "N"})]))
    assert df["SDI_PRTY.SRVY_AGRMNT"].tolist() == ["N"]
    assert modificados.empty


def test_ho_no_cambia_en_servicio_publico_ni_si_ya_era_y(obj):
    df, modificados = obj.fn_mod_col_ho(
        pd.DataFrame([fila_cmdm("PUB", tipo="VU"), fila_cmdm("YA", encuesta="Y")])
    )
    assert df["SDI_PRTY.SRVY_AGRMNT"].tolist() == ["N", "Y"]
    assert modificados.empty


def test_separar_vin(obj):
    df = pd.DataFrame([fila_cmdm("A"), fila_cmdm("B")])
    no_dda, dda = obj.fn_separar_vin(["B"], df)
    assert no_dda["SDI_VHCL.VIN"].tolist() == ["A"]
    assert dda["SDI_VHCL.VIN"].tolist() == ["B"]


def test_fechas_dda_reemplazan_solo_si_existen(obj):
    df = pd.DataFrame(
        [fila_cmdm(v, **{"SDI_VHCL.DLVRY_DT": "original"}) for v in ("A", "B")]
    )
    fechas = pd.DataFrame(
        [["A", "01/12/2026", "01/12/2026 12:00:00"]],
        columns=["SDI_VHCL.VIN", "FECHA_DATE", "FECHA_DATETIME"],
    )
    res = obj.fn_actualizar_fechas_archivo(obj.fn_fusionar_dataframes_merge(df, fechas))
    assert res["SDI_VHCL.DLVRY_DT"].tolist() == ["01/12/2026", "original"]
    assert res["SDI_VHCL.LAST_UPDATE_DATE"].tolist()[0] == "01/12/2026 12:00:00"
    assert "FECHA_DATE" not in res.columns


def test_datos_nulos_y_telefonos(obj):
    df = pd.DataFrame({"SDI_PRTY.PHN_NMBR_1": [3001234567.0, None], "OTRA": ["x", None]})
    res = obj.fn_tratar_datos_nulos(df)
    assert res["SDI_PRTY.PHN_NMBR_1"].tolist() == [3001234567, ""]
    assert res["OTRA"].tolist() == ["x", ""]


def test_eliminar_publicos(obj):
    df = pd.DataFrame([fila_cmdm("A"), fila_cmdm("PUB", tipo="VU")])
    assert obj.fn_eliminar_pub_cmdm(df)["SDI_VHCL.VIN"].tolist() == ["A"]
