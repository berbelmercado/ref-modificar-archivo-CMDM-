<#
Compila main.exe con PyInstaller (one-folder, sin consola) para desplegar en producción.

Incluye el .env de la raíz del proyecto en <carpeta del exe>\_internal\.env (resource_path
usa sys._MEIPASS). Al desplegar reemplaza al .env de producción: debe ser la configuración
correcta para ese servidor.

NO empaqueta log/, backup/ ni recursos/: en producción esas carpetas guardan datos de
ejecución y deben conservarse.

Uso (desde la raíz del proyecto, con el .venv creado):
    .\build_exe.ps1                       # salida en output\<ddMMyyyy>\main
    .\build_exe.ps1 -Destino output\prueba
#>
param(
    [string]$Destino = "output\$(Get-Date -Format ddMMyyyy)"
)

$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot

$py = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
if (-not (Test-Path $py)) { throw "No existe .venv. Créelo e instale requeriments.txt antes de compilar." }

& $py -c "import sys; sys.exit(0 if sys.version_info >= (3, 12) else 1)"
if ($LASTEXITCODE -ne 0) { throw "Se requiere Python 3.12 o superior." }

# Compilar solo código versionado: sin cambios pendientes en archivos rastreados.
$pendientes = git status --porcelain --untracked-files=no
if ($pendientes) { throw "Hay cambios sin commit:`n$pendientes" }
$rama   = git rev-parse --abbrev-ref HEAD
$commit = git rev-parse --short HEAD

$envOrigen = Join-Path $PSScriptRoot '.env'
if (-not (Test-Path $envOrigen)) { throw "No existe .env en la raíz del proyecto; es obligatorio para compilar." }

$trabajo = Join-Path $PSScriptRoot 'output\build_tmp'
$icono   = Join-Path $PSScriptRoot 'logo.ico'
$argsIcono = @()
if (Test-Path $icono) { $argsIcono = @('--icon', $icono) }

& $py -m PyInstaller --noconfirm --clean --onedir --windowed --name main `
    --distpath (Join-Path $PSScriptRoot $Destino) `
    --workpath $trabajo --specpath $trabajo `
    @argsIcono `
    (Join-Path $PSScriptRoot 'main.py')
if ($LASTEXITCODE -ne 0) { throw "PyInstaller falló (código $LASTEXITCODE)." }

Remove-Item -Recurse -Force $trabajo

$salida = Join-Path $PSScriptRoot "$Destino\main"
Copy-Item $envOrigen (Join-Path $salida '_internal\.env')

@"
Compilación: $(Get-Date -Format 'yyyy-MM-dd HH:mm')
Rama: $rama
Commit: $commit

DESPLIEGUE EN PRODUCCIÓN
ATENCIÓN: este build INCLUYE _internal\.env (copiado del proyecto al compilar) y
reemplaza al .env de producción. Verificar antes que su configuración sea la de producción.

1. Renombrar la carpeta actual del exe como respaldo (ej. main_respaldo_ddMMyyyy).
2. Copiar esta carpeta 'main' en su lugar.
3. Copiar desde el respaldo a la nueva carpeta _internal\ (este build NO las incluye):
     _internal\log\
     _internal\backup\
     _internal\recursos\
4. Ejecutar main.exe manualmente y revisar _internal\log\log.txt.
5. Para volver atrás: eliminar la carpeta nueva y restaurar el nombre del respaldo
   (el respaldo conserva el .env anterior).
"@ | Set-Content -Encoding utf8 (Join-Path $salida 'VERSION_Y_DESPLIEGUE.txt')

Write-Host "Listo: $salida ($rama @ $commit)"
