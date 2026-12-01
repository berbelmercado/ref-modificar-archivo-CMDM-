"""
Módulo resolver_rutas.py

Este módulo proporciona una función para resolver rutas absolutas a partir de rutas relativas, útil para acceder a archivos y recursos tanto en desarrollo como en aplicaciones empaquetadas (por ejemplo, con PyInstaller).

Dependencias:
-------------
- os: Para manipulación de rutas y acceso al sistema de archivos.
- sys: Para acceder a variables del sistema y detectar el entorno de ejecución.

Funciones:
----------
- resource_path(ruta_relativa):
    Resuelve la ruta absoluta de un recurso a partir de una ruta relativa.
    Si la aplicación está empaquetada (por ejemplo, con PyInstaller), utiliza la variable sys._MEIPASS como base.
    Si no, utiliza el directorio actual como base.

Parámetros:
-----------
- ruta_relativa : str
    Ruta relativa del recurso a resolver.

Retorna:
--------
- str: Ruta absoluta del recurso.

Notas:
------
- Esta función es especialmente útil para aplicaciones que deben funcionar tanto en desarrollo como en producción empaquetada.
- Si sys._MEIPASS no existe (no está empaquetado), se usa el directorio actual.
"""
import os
import sys

def resource_path(ruta_relativa):
    """
    Resuelve la ruta absoluta de un recurso a partir de una ruta relativa.

    Parameters:
    -----------
    ruta_relativa : str
        Ruta relativa del recurso.

    Returns:
    --------
    str: Ruta absoluta del recurso.
    """
    try:
        base_path = sys._MEIPASS
    except Exception:
        base_path = os.path.abspath(".")
    return os.path.join(base_path,ruta_relativa)
