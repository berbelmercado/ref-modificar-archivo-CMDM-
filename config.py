from dotenv import load_dotenv
from servicios.resolver_rutas import resource_path
from os import getenv, makedirs, path

#Cargamos el archivo .env
load_dotenv(resource_path('.env'))


#conexion a base de datos
SERVIDOR_SQL = getenv('SERVIDOR_SQL')
USUARIO_SQL = getenv('USUARIO_SQL')
BASE_DE_DATOS=getenv('BD_DATASTEWARD')
BD_DATASTEWARD=getenv('BD_DATASTEWARD')
CONTRASENA_SQL = getenv('CONTRASENA_SQL')

#conexion servidor FTP
SERVIDOR_FTP=getenv('SERVIDOR_FTP')
USUARIO_FTP=getenv('USUARIO_FTP')
CONTRASENA_FTP=getenv('CONTRASENA_FTP')

#Ruta a archivos
RUTA_LOG=resource_path(getenv('RUTA_LOG'))
NOMBRE_ARCHIVO_DESCARGA=getenv('NOMBRE_ARCHIVO_DESCARGA')
NOMBRE_ARCHIVO_CARGA=getenv('NOMBRE_ARCHIVO_CARGA')
RUTA_GUARDAR_ARCHIVO=resource_path(getenv('RUTA_GUARDAR_ARCHIVO'))
RUTA_GUARDAR_ARCHIVO_PR=resource_path(getenv('RUTA_GUARDAR_ARCHIVO_PR'))
RUTA_ARCHIVO_BACUP=resource_path(getenv('RUTA_ARCHIVO_BACUP'))
RUTA_ARCHIVO_CORREO=resource_path(getenv('RUTA_ARCHIVO_CORREO'))
NOMBRE_ARCHIVO_CORREO= getenv('NOMBRE_ARCHIVO_CORREO')

#Creamos las carpetas de trabajo si no existen (log, recursos, backup).
#Sin la carpeta del log no se puede registrar ningún error y la tarea fallaría sin rastro.
for _ruta in (RUTA_LOG, RUTA_GUARDAR_ARCHIVO, RUTA_GUARDAR_ARCHIVO_PR, RUTA_ARCHIVO_BACUP, RUTA_ARCHIVO_CORREO):
    makedirs(path.dirname(_ruta), exist_ok=True)

#Envío de correo
CORREO_REMITENTE = getenv('CORREO_REMITENTE')
SERVIDOR_SMTP = getenv('SERVIDOR_SMTP')
PUERTO_SERVIDOR_SMTP = getenv('PUERTO_SERVIDOR_SMTP')
ASUNTO_CORREO = getenv('ASUNTO_CORREO')
MENSAJE_CORREO = getenv('MENSAJE_CORREO')
NOMBRE_ADJUNTO_CORREO= getenv('NOMBRE_ADJUNTO_CORREO')

#Correo errores
ASUNTO_CORREO_ERROR=getenv('ASUNTO_CORREO_ERROR')
MENSAJE_CORREO_ERROR = getenv('MENSAJE_CORREO_ERROR')
NOMBRE_ARCHIVO_ERROR = getenv('NOMBRE_ARCHIVO_ERROR')
RANGO_FECHA_CONSULTA= getenv('RANGO_FECHA_CONSULTA')

COLUMNA_ARCHIVO_CMDM = getenv('COLUMNA_ARCHIVO_CMDM').split(',')

#Tiempos máximos de espera en segundos (opcionales en .env).
#Evitan que la tarea quede colgada indefinidamente si un servidor no responde.
TIMEOUT_FTP = int(getenv('TIMEOUT_FTP', '120'))                    # por operación de red, no por transferencia completa
TIMEOUT_SMTP = int(getenv('TIMEOUT_SMTP', '60'))
TIMEOUT_SQL_CONEXION = int(getenv('TIMEOUT_SQL_CONEXION', '30'))   # inicio de sesión en SQL Server
TIMEOUT_SQL_CONSULTA = int(getenv('TIMEOUT_SQL_CONSULTA', '600'))  # por sentencia; 0 = sin límite