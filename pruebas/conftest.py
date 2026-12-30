"""
Configuración común de las pruebas.

Ninguna prueba puede llegar a producción: las conexiones reales (SQL, FTP y SMTP) quedan
bloqueadas y las rutas de trabajo (log, CMDM, Excel y backup) apuntan a una carpeta temporal.
"""

import ftplib
import smtplib
import sys
from pathlib import Path

import pyodbc
import pytest

RAIZ = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RAIZ))

import config


@pytest.fixture(autouse=True)
def entorno_aislado(monkeypatch, tmp_path):
    """Bloquea las conexiones reales y redirige los archivos a una carpeta temporal."""

    def bloqueado(*args, **kwargs):
        raise AssertionError("Una prueba intentó abrir una conexión real")

    monkeypatch.setattr(pyodbc, "connect", bloqueado)
    monkeypatch.setattr(ftplib, "FTP", bloqueado)
    monkeypatch.setattr(smtplib, "SMTP", bloqueado)

    monkeypatch.setattr(config, "RUTA_LOG", str(tmp_path / "log.txt"))
    monkeypatch.setattr(config, "RUTA_GUARDAR_ARCHIVO", str(tmp_path / "CMDM"))
    monkeypatch.setattr(config, "RUTA_ARCHIVO_CORREO", str(tmp_path) + "/")
    monkeypatch.setattr(config, "NOMBRE_ARCHIVO_CORREO", "correo.xlsx")
    monkeypatch.setattr(config, "RUTA_ARCHIVO_BACUP", str(tmp_path / "backup_"))
    monkeypatch.setattr(config, "RANGO_FECHA_CONSULTA", "-30")
    return tmp_path
