# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Overview

Batch job (no UI) that processes the **CMDM** survey file: it downloads the file from FTP, enriches and filters it against SQL Server (`DATASTEWARD`, `SGS`, `SISC`, `CONEXION` databases), uploads the regenerated file back to FTP, and emails a change report (Excel) or an error notice. Everything in the code must be written in Spanish: comments, docstrings (`Parámetros:`, `Retorna:`), log messages, identifiers and tests, as well as commit messages, PRs and the rest of the documentation. Only this file may stay in English.

## Commands

Windows / PowerShell, using the project venv (`.venv`, Python 3.13 from `C:\Program Files\Python313`):

```powershell
.\.venv\Scripts\Activate.ps1
pip install -r requeriments.txt      # note the filename's spelling
python main.py                       # runs the full pipeline against the real FTP/DB/SMTP
.\build_exe.ps1                      # builds output\<ddMMyyyy>\main\main.exe
```

- **Python 3.12+ is required**, despite the README saying 3.8+: the code uses f-strings that reuse the same quote type inside `{}` (e.g. `f'...{d['error']}'`).
- Running `main.py` has real side effects: it deletes and replaces the file on the production FTP, writes to SQL tables, and sends emails. Don't run it casually.
- **Testing:** `python -m pytest pruebas -rs` (needs `pip install pytest`; it is not in `requeriments.txt`). `conftest.py` blocks real SQL/FTP/SMTP connections and redirects every working file to a temp folder. `test_bd_local.py` runs the real queries and the full pipeline against production copies on the dev machine's SQL Server (`DATASTEWARD_PRUEBAS`, `SGS_PRUEBAS`, `SISC_PRUEBAS`, and `Conexion_Analisis`, which belongs to another project and is read-only here) in one transaction that is always rolled back. It is skipped if the copies are unavailable, so check for skips. It uses ODBC Driver 17 because the legacy `{SQL Server}` driver used in production cannot connect to that server; driver-specific behavior is therefore not covered. The dev machine has no network access to the production SQL Server, FTP or SMTP: state clearly what could not be tested; real validation happens on the production run. `DOCUMENTACION/prueba.py` is an old ad-hoc scratch script. There is no linter.
- **Build:** `build_exe.ps1` runs PyInstaller (one-folder, windowed, no console). It refuses to build with uncommitted tracked changes, uses `logo.ico` from the repo root if present, and writes `VERSION_Y_DESPLIEGUE.txt` (commit + deploy steps) next to the exe. It copies the project's `.env` into `_internal\.env` (required; the build fails without it), so deploying replaces production's `.env`: make sure it holds the production configuration. It deliberately does **not** bundle `log/`, `backup/` or `recursos/`: when deploying, keep production's `_internal\log\`, `_internal\backup\` and `_internal\recursos\`. `DOCUMENTACION/auto-py.json` is obsolete (paths from another machine).
- `requeriments.txt` pins `setuptools==75.8.0`: setuptools 81+ drops `pkg_resources`, which `altgraph` (a PyInstaller 6.11.1 dependency) still imports. `build_exe.ps1` is saved as UTF-8 **with BOM** so Windows PowerShell 5.1 reads its accents correctly.

## Configuration

- All settings (SQL/FTP/SMTP credentials, local paths, file names, email texts, and `COLUMNA_ARCHIVO_CMDM`, the comma-separated list of CMDM columns) come from `.env`, loaded by `config.py`. Modules read `config.X`; never hardcode these values.
- Paths go through `servicios/resolver_rutas.resource_path()`, which resolves against `sys._MEIPASS` when frozen by PyInstaller and against the current working directory otherwise. Run from the repo root so the relative paths (`recursos/CMDM`, `log/log.txt`, `backup/...`) resolve.
- The remote FTP directory is **not** in `.env`; it is read at runtime from `CONEXION..TADEM03_PARAMETROS` (`servicios/consultar_ruta_ftp.py`). The email recipients also come from that table.
- SQL connections use pyodbc with `DRIVER={SQL Server}`, the legacy driver built into Windows (so the exe needs no extra ODBC install).
- Timeouts come from `config.py` defaults (`TIMEOUT_FTP=120`, `TIMEOUT_SMTP=60`, `TIMEOUT_SQL_CONEXION=30`, `TIMEOUT_SQL_CONSULTA=600` per statement) and can be overridden in `.env`, where they are present but commented out.
- On import, `config.py` creates the `log/`, `recursos/` and `backup/` folders if missing. Without the log folder no error could be recorded.

## Architecture

The package names follow an MVC-like split, though not strictly:

- `controlador/`: orchestration. `GestionFTP` (download, delete, upload), `ControladorGestionCorreos` (looks up recipients, then sends), `ControladorGestionArchivoCmdm` (the data pipeline).
- `modelo/`: I/O and data logic. `ConexionFTP` (ftplib), `ConsultasSql` (all SQL lives here), `ProcesarArchivo` (pandas transformations, which call `ConsultasSql`).
- `servicios/`: small helpers (FTP path lookup, recipient lookup, `resource_path`).
- `vista/`: outputs. SMTP email senders and `crea_log` (appends timestamped lines to `log/log.txt`).

**Error convention:** functions don't raise. They return dicts such as `{'exito': bool, 'data': ..., 'error': ...}` (pipeline steps use `{'ok': bool, 'error': ...}`), log failures with `crea_log`, and callers branch on the flag. Keep to this pattern. As a safety net, each pipeline step and `main()` (via `ejecutar()`) also catch unexpected exceptions, log the traceback and send the error email; the windowed exe would otherwise die silently.

**Top-level flow (`main.py`):** download from FTP → `fn_gestion_archivo()` (leaves DB changes pending) → delete the original on FTP → upload the new file → commit the DB changes → modifications email. Any failure rolls back, sends the error email and stops. The download and upload use the same file name. The FTP keeps a copy of the original file, so the job does not need to back it up or restore it on the FTP.

**Data pipeline (`ControladorGestionArchivoCmdm.fn_gestion_archivo`):** an ordered list of `_step(ctx)` methods sharing a `ctx` dict. The first step that fails stops the pipeline and gets logged. To change behavior, add, remove or reorder steps in the `pasos` list. Key domain logic:
- The CMDM file is `;`-separated CSV, keyed on `SDI_VHCL.VIN`. An empty file is valid: the pipeline continues with an empty DataFrame and the output is built from the DB alone. If the file does not exist on the FTP, `main()` stops and sends the error email.
- VINs already delivered according to `DATASTEWARD.reporte_dda` stay in the file. Those not yet delivered are parked in the `DATASTEWARD.delta_cmdm_file` table, and pending/delivered rows from that table (plus "reenvíos", i.e. resends) are merged back in later runs. Resends travel without a DDA date and stay at `estado=0` on purpose: they force the data through even if the VIN is not delivered in DDA. An `ESTADO` helper column is added on read and dropped before writing.
- `fn_mod_col_ho` sets `SDI_PRTY.SRVY_AGRMNT` to `Y` for private vehicles (`VHCL_TYP_CD == 'VP'`) whose four communication agreements are all `Y`.
- Public-service vehicles are removed from the final file.
- Outputs: the regenerated CMDM (overwrites `RUTA_GUARDAR_ARCHIVO`), an Excel report for the email (also inserted into `DATASTEWARD..historial_email`), and a backup of the original file at `backup/CMDM_<ddmmYYYY.HHMMSS>`.

## SQL Server pitfalls

- **Max 2100 parameters per statement (error 8003).** Never build `IN (?, ?, ...)` with one parameter per VIN directly. Write the query with a literal `{placeholders}` marker (not an f-string) and run it through `ConsultasSql._ejecutar_in_por_bloques`, which removes duplicates and executes in chunks of 2000. This error caused the production failure of 2026-12-01.
- **`''` in a date column becomes `1900-01-01`.** pandas code fills missing dates with `""` for the email Excel. Before inserting, send `None` instead (see `fn_insertar_data_historial_email`, which converts `Fecha de entrega DDA` on a copy so the Excel stays unchanged). `historial_email.FechaEntregaDDA` accepts `NULL`.
- **One transaction per run.** The pipeline opens a single connection (`_abrir_transaccion`), and nothing is committed until `main()` calls `fn_confirmar_cambios()` after the FTP upload; any earlier failure rolls everything back. `ConsultasSql.desconectar()` never commits. Consequences:
  - If the upload succeeds but the commit fails, those VINs are sent again on the next run (preferred over losing them; Corporate excludes duplicates).
  - Other sessions reading `delta_cmdm_file` wait until the run commits, FTP upload included.
  - `fn_consul_info_email` uses its own connection on purpose: a deadlock (1205) rolls back the whole transaction, so retrying inside the main one would silently lose earlier writes. Never add retries inside the main transaction.
  - `setinputsizes()` persists on the shared cursor; insert through `ConsultasSql._insertar_dataframe`, which clears it.
- Inserts into `delta_cmdm_file` are positional (`VALUES (...)` without a column list) and don't check for existing VINs: reprocessing the same file inserts duplicates. `typeToSize` must return exactly one entry per DataFrame column, in `INSERT` order.

## Repo notes

- Git remote: `github.com/berbelmercado/ref-modificar-archivo-CMDM-` (public repo). `.gitignore` excludes `.env`, runtime data, `DOCUMENTACION/` and `logo.ico` (brand logo; keep it out of the public repo).
- `backup/`, `log/`, `output/`, and `recursos/CMDM` are runtime data or build artifacts, not source.
- `DOCUMENTACION/` holds the Word user and technical manuals plus *older copies* of `main.py` and the CMDM controller. Edit the root-level modules, not those copies.
- `.env` contains live credentials.
