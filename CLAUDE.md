# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Overview

Batch job (no UI, no tests) that processes the **CMDM** survey file: it downloads the file from FTP, enriches and filters it against SQL Server (`DATASTEWARD`, `SGS`, `CONEXION` databases), uploads the regenerated file back to FTP, and emails a change report (Excel) or an error notice. The code, comments, log messages and identifiers are in Spanish; keep new code consistent with that.

## Commands

Windows / PowerShell, using the project venv (`.venv`, built with Python 3.13):

```powershell
.\.venv\Scripts\Activate.ps1
pip install -r requeriments.txt      # note the filename's spelling
python main.py                       # runs the full pipeline against the real FTP/DB/SMTP
```

- There is no test suite or linter. `DOCUMENTACION/prueba.py` is an ad-hoc scratch script for manually exercising individual pieces (FTP, mail, `ProcesarArchivo` steps).
- **Python 3.12+ is required**, despite the README saying 3.8+: the code uses f-strings that reuse the same quote type inside `{}` (e.g. `f'...{d['error']}'`).
- Running `main.py` has real side effects: it deletes and replaces the file on the production FTP, writes to SQL tables, and sends emails. Don't run it casually.
- Distributed as a Windows executable built with PyInstaller via auto-py-to-exe (`DOCUMENTACION/auto-py.json`): one-folder, windowed (no console), bundling `.env`, `config.py`, `backup/`, `log/`, `recursos/`. Builds go in `output/`.

## Configuration

- All settings (SQL/FTP/SMTP credentials, local paths, file names, email texts, and `COLUMNA_ARCHIVO_CMDM`, the comma-separated list of CMDM columns) come from `.env`, loaded by `config.py`. Modules read `config.X`; never hardcode these values.
- Paths go through `servicios/resolver_rutas.resource_path()`, which resolves against `sys._MEIPASS` when frozen by PyInstaller and against the current working directory otherwise. Run from the repo root so the relative paths (`recursos/CMDM`, `log/log.txt`, `backup/...`) resolve.
- The remote FTP directory is **not** in `.env`; it is read at runtime from `CONEXION..TADEM03_PARAMETROS` (`servicios/consultar_ruta_ftp.py`). The email recipients also come from that table.
- SQL connections use pyodbc with `DRIVER={SQL Server}` (Windows ODBC).

## Architecture

The package names follow an MVC-like split, though not strictly:

- `controlador/`: orchestration. `GestionFTP` (download, delete, upload), `ControladorGestionCorreos` (looks up recipients, then sends), `ControladorGestionArchivoCmdm` (the data pipeline).
- `modelo/`: I/O and data logic. `ConexionFTP` (ftplib), `ConsultasSql` (all SQL lives here), `ProcesarArchivo` (pandas transformations, which call `ConsultasSql`).
- `servicios/`: small helpers (FTP path lookup, recipient lookup, `resource_path`).
- `vista/`: outputs. SMTP email senders and `crea_log` (appends timestamped lines to `log/log.txt`).

**Error convention:** functions don't raise. They return dicts such as `{'exito': bool, 'data': ..., 'error': ...}` (pipeline steps use `{'ok': bool, 'error': ...}`), log failures with `crea_log`, and callers branch on the flag. Keep to this pattern.

**Top-level flow (`main.py`):** download from FTP → `fn_gestion_archivo()` → delete the original on FTP → upload the new file → modifications email. Any failure sends the error email and stops.

**Data pipeline (`ControladorGestionArchivoCmdm.fn_gestion_archivo`):** an ordered list of `_step(ctx)` methods sharing a `ctx` dict. The first step that fails stops the pipeline and gets logged. To change behavior, add, remove or reorder steps in the `pasos` list. Key domain logic:
- The CMDM file is `;`-separated CSV, keyed on `SDI_VHCL.VIN`. A missing or empty download is valid: the pipeline continues with an empty DataFrame and the output is built from the DB alone.
- VINs already delivered according to `DATASTEWARD.reporte_dda` stay in the file. Those not yet delivered are parked in the `DATASTEWARD.delta_cmdm_file` table, and pending/delivered rows from that table (plus "reenvíos", i.e. resends) are merged back in later runs. An `ESTADO` helper column is added on read and dropped before writing.
- `fn_mod_col_ho` sets `SDI_PRTY.SRVY_AGRMNT` to `Y` for private vehicles (`VHCL_TYP_CD == 'VP'`) whose four communication agreements are all `Y`.
- Public-service vehicles are removed from the final file.
- Outputs: the regenerated CMDM (overwrites `RUTA_GUARDAR_ARCHIVO`), an Excel report for the email (also inserted into `DATASTEWARD..historial_email`), and a backup of the original file at `backup/CMDM_<ddmmYYYY.HHMMSS>`.

## Repo notes

- Git remote: `github.com/berbelmercado/ref-modificar-archivo-CMDM-` (public repo). `.gitignore` excludes `.env`, runtime data and `DOCUMENTACION/`.
- `backup/`, `log/`, `output/`, and `recursos/CMDM` are runtime data or build artifacts, not source.
- `DOCUMENTACION/` holds the Word user and technical manuals plus *older copies* of `main.py` and the CMDM controller. Edit the root-level modules, not those copies.
- `.env` contains live credentials.
