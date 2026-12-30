"""Datos ficticios compartidos por las pruebas."""

import config

ACUERDOS = [
    "SDI_PRTY.CMMNCTN_AGRMNT_EML_REN",
    "SDI_PRTY.CMMNCTN_AGRMNT_PST_REN",
    "SDI_PRTY.CMMNCTN_AGRMNT_PHN_REN",
    "SDI_PRTY.CMMNCTN_AGRMNT_SMS_REN",
]


def fila_cmdm(vin, tipo="VP", acuerdos="Y", encuesta="N", **otros):
    """Fila completa del CMDM (todas las columnas de config, incluida ESTADO)."""
    fila = {columna: "" for columna in config.COLUMNA_ARCHIVO_CMDM}
    fila.update({acuerdo: acuerdos for acuerdo in ACUERDOS})
    fila.update(
        {
            "SDI_VHCL.VIN": vin,
            "SDI_VHCL.VHCL_TYP_CD": tipo,
            "SDI_PRTY.SRVY_AGRMNT": encuesta,
            "ESTADO": "false",
        }
    )
    fila.update(otros)
    return fila


def fila_email(vin, fecha_dda=None):
    """Fila con las 18 columnas que devuelve fn_consulta_info_vin_email."""
    return (
        "123", "Ana", "Prueba", "ana@example.com", "300", vin, "Particular", "1",
        "Sala", "2026-12-01", "", "Y", "Y", "Y", "Y", "Persona Natural", "", fecha_dda,
    )
