"""
Módulo consulta_correos_destinatarios.py

Este módulo define la clase ConsultaCorreosDestinatarios, encargada de consultar los correos electrónicos de los destinatarios para el envío de notificaciones y reportes relacionados con el sistema CMDM. 
La consulta se realiza a través de la base de datos SQL Server y los resultados se registran en el log para trazabilidad.

Clases:
-------
ConsultaCorreosDestinatarios
    - Proporciona un método estático para consultar los correos de los destinatarios desde la base de datos.

Dependencias:
-------------
- ConsultasSql: Clase para ejecutar consultas en la base de datos SQL Server.
- crea_log: Función para registrar eventos y errores en el log.

Métodos:
--------
- fn_consulta_correos():
    Consulta los correos electrónicos de los destinatarios desde la base de datos.
    Retorna un diccionario con el estado de la operación y los datos obtenidos.
    Registra en el log los errores de conexión o consulta.

Notas:
------
- El método fn_consulta_correos es estático y puede ser llamado sin instanciar la clase.
- Si la conexión a la base de datos falla o la consulta no es exitosa, se registra el error en el log y se retorna un diccionario indicando el fallo.
"""
from modelo.consultas_sql import  ConsultasSql
from vista.crear_log import crea_log

class ConsultaCorreosDestinatarios:
    """
    Clase para la consulta de correos electrónicos de destinatarios desde la base de datos SQL Server.
    """

    @staticmethod
    def fn_consulta_correos():
        """
        Consulta los correos electrónicos de los destinatarios desde la base de datos.

        Returns:
        --------
        dict: {'exito': True, 'data': lista_correos} si la consulta es exitosa,
              {'exito': False, 'data': None} si ocurre un error.
        """
        obj_sql = ConsultasSql()
        exc_conexion_sql = None
        estado_conexion_sql = None

        #Nos conectamos a la base de datos
        estado_conexion_sql, exc_conexion_sql = obj_sql.conectar_db_conexion()

        if estado_conexion_sql:
            dic_retorno_consulta = obj_sql.fn_consultar_destinatarios() #realizamos la consulta a la bd
            if dic_retorno_consulta['exito']:
                obj_sql.desconectar()
                return {'exito':True, 'data':dic_retorno_consulta['data']} #Retornamos  con los datos obtenidos
            else:
                obj_sql.desconectar()
                crea_log( f'No se pudo obtener correo de destinatarios: {dic_retorno_consulta['error']}\n')
                return {'exito':False, 'data':None}
        else:
            crea_log(f'Error al conectar a la base de datos: {exc_conexion_sql}\n')
            return{'exito':False, 'data':None}