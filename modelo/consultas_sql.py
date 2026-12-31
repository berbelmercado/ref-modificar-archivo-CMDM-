"""
Módulo consultas_sql.py

Este módulo define la clase ConsultasSql, encargada de gestionar la conexión y las operaciones con la base de datos SQL Server para el sistema de encuestas CMDM.
Incluye métodos para consultar, insertar, actualizar y validar información relacionada con VINs, reportes DDA, destinatarios de correo, rutas FTP y otros datos relevantes.

Clases:
-------
ConsultasSql
    - Encapsula la lógica para conectar a la base de datos, ejecutar consultas y manejar resultados y errores.

Atributos:
----------
- __server: Servidor SQL.
- __database: Base de datos.
- __username: Usuario de la base de datos.
- __password: Contraseña de la base de datos.
- __cursor: Cursor de la conexión SQL.

Métodos:
--------
- conectar_db_conexion(self): Conecta a la base de datos SQL Server.
- desconectar(self): Cierra la conexión sin confirmar los cambios pendientes.
- confirmar(self): Guarda los cambios de la transacción (commit).
- revertir(self): Descarta los cambios sin confirmar (rollback).
- fn_consultar_ruta_ftp(self): Consulta la ruta FTP desde la base de datos.
- fn_consultar_fechas_vin(self, lista_vin): Consulta las fechas de entrega DDA para una lista de VINs.
- fn_consultar_destinatarios(self): Consulta los destinatarios de correos electrónicos.
- fn_consulta_estado_dda(self, lista_vin): Consulta el estado de entrega DDA para una lista de VINs.
- fn_insertar_vin_delta_cmdm(self, df_vin_no_dda): Inserta datos de VINs no entregados en DDA en la tabla temporal delta_cmdm_file.
- typeToSize(self, df): Determina los tamaños de los tipos de datos para la inserción en la base de datos.
- fn_validar_vin_cmdm_dda(self): Valida los VINs entregados en DDA y tipo de vehículo VP en la tabla delta_cmdm_file.
- fn_actu_estado_cmdm(self, lista_vin): Actualiza el estado de los VINs en la tabla delta_cmdm_file.
- fn_reenvio_vin_cmdm(self): Consulta los VINs que requieren reenvío en la tabla delta_cmdm_file.
- fn_consulta_info_vin_email(self, lista_vin): Consulta información detallada de los VINs para envío de correos.
- fn_validar_vin_dda_publicos(self): Valida los VINs de servicio público entregados en DDA.

Dependencias:
-------------
- pyodbc: Conexión y operaciones con SQL Server.
- config: Variables de configuración (servidor, base de datos, usuario, contraseña).

Notas:
------
- Todos los métodos retornan diccionarios con claves 'exito', 'data' y 'error' para facilitar el manejo de resultados y errores.
- El módulo está diseñado para ser utilizado por otros componentes del sistema que requieren interacción con la base de datos.
- Se recomienda validar que las listas de VINs no estén vacías antes de ejecutar consultas con parámetros.

"""

import pyodbc
from pandas.api import types as pd_types
import config


class ConsultasSql:
    """
    Clase para la gestión de consultas y operaciones en la base de datos SQL Server para el sistema CMDM.
    """

    # Constructor
    def __init__(self):
        """
        Inicializa la conexión con los parámetros definidos en el archivo de configuración.
        """
        self.__server = config.SERVIDOR_SQL
        self.__database = config.BASE_DE_DATOS
        self.__username = config.USUARIO_SQL
        self.__password = config.CONTRASENA_SQL
        self.__cursor = None
        self.__conexion = None

    def conectar_db_conexion(self):
        """
        Conecta a la base de datos SQL Server.

        Retorna:
        --------
        tuple: (True, None) si la conexión es exitosa, (False, ex) si ocurre un error.
        """
        try:
            self.__conexion = pyodbc.connect(
                f"DRIVER={{SQL Server}};SERVER={self.__server};DATABASE={self.__database};UID={self.__username};PWD={self.__password}",
                timeout=config.TIMEOUT_SQL_CONEXION,
            )
            # Tiempo máximo por sentencia SQL (0 = sin límite)
            self.__conexion.timeout = config.TIMEOUT_SQL_CONSULTA
            self.__cursor = self.__conexion.cursor()
            return True, None
        except pyodbc.Error as ex:
            return False, ex

    def desconectar(self):
        """
        Cierra la conexión a la base de datos, si está abierta.

        No confirma los cambios: lo que no se haya guardado con confirmar() se descarta.
        """
        conexion, self.__conexion, self.__cursor = self.__conexion, None, None
        if conexion is not None:
            try:
                conexion.close()
            except pyodbc.Error:
                pass  # Conexión ya caída: SQL Server revierte lo pendiente

    def confirmar(self):
        """
        Guarda de forma definitiva los cambios hechos desde que se abrió la conexión.

        Retorna:
        --------
        dict: {'exito': True, 'error': None} o {'exito': False, 'error': ex}
        """
        try:
            self.__conexion.commit()
            return {"exito": True, "error": None}
        except Exception as ex:
            return {"exito": False, "error": ex}

    def revertir(self):
        """
        Descarta los cambios sin confirmar. No hace nada si no hay conexión abierta.

        Retorna:
        --------
        dict: {'exito': True, 'error': None} o {'exito': False, 'error': ex}
        """
        try:
            if self.__conexion is not None:
                self.__conexion.rollback()
            return {"exito": True, "error": None}
        except Exception as ex:
            return {"exito": False, "error": ex}

    def _insertar_dataframe(self, sql_query, dataframe):
        """
        Ejecuta un INSERT parametrizado con todas las filas del DataFrame.

        El cursor se comparte durante toda la ejecución y setinputsizes() se conserva
        entre sentencias, por eso los tamaños se limpian siempre al terminar.
        """
        try:
            self.__cursor.setinputsizes(self.typeToSize(dataframe))
            self.__cursor.executemany(sql_query, dataframe.values.tolist())
        finally:
            self.__cursor.setinputsizes(None)

    # SQL Server admite como máximo 2100 parámetros por consulta (error 8003).
    # Las consultas con IN (...) se ejecutan en bloques por debajo de ese límite.
    TAMANO_BLOQUE_IN = 2000

    def _ejecutar_in_por_bloques(self, sql_query, lista_valores, retorna_filas=True):
        """
        Ejecuta una consulta con un IN parametrizado, dividiendo los valores en bloques.

        Parámetros:
        -----------
        sql_query : str
            Consulta que contiene el marcador literal {placeholders} dentro del IN.
        lista_valores : list
            Valores para el IN. Se eliminan duplicados conservando el orden.
        retorna_filas : bool
            True para consultas SELECT (acumula fetchall de cada bloque).

        Retorna:
        --------
        list: Filas de todos los bloques (lista vacía si no hay valores o no retorna filas).
        """
        valores = list(dict.fromkeys(lista_valores))
        filas = []

        for inicio in range(0, len(valores), self.TAMANO_BLOQUE_IN):
            bloque = valores[inicio : inicio + self.TAMANO_BLOQUE_IN]
            placeholders = ", ".join(["?"] * len(bloque))
            self.__cursor.execute(
                sql_query.replace("{placeholders}", placeholders), bloque
            )
            if retorna_filas:
                filas.extend(self.__cursor.fetchall())

        return filas

    def fn_consultar_ruta_ftp(self):
        """
        Consulta la ruta FTP desde la base de datos.

        Retorna:
        --------
        dict: {'exito': True, 'data': ruta_ftp, 'error': None} o {'exito': False, 'data': None, 'error': ex}
        """
        try:
            # query sql
            sql_query = """SELECT CADEM03_VALOR
                            FROM CONEXION..[TADEM03_PARAMETROS]
                            WHERE CADEM03_DESCRIPCION LIKE'Ruta ftp'
                        """

            self.__cursor.execute(sql_query)

            ruta_ftp = self.__cursor.fetchall()[0]

            return {"exito": True, "data": ruta_ftp[0], "error": None}

        except Exception as ex:
            return {"exito": False, "data": None, "error": ex}

    def fn_consultar_fechas_vin(self, lista_vin):
        """
        Consulta las fechas de entrega DDA para una lista de VINs.

        Parámetros:
        -----------
        lista_vin : list
            Lista de VINs a consultar.

        Retorna:
        --------
        dict: {'exito': True, 'data': lista_vin} o {'exito': False, 'error': ex}
        """
        try:
            # Consulta sql
            sql_query = """SELECT vin,
                            CONVERT(VARCHAR,fecha_entrega,103) AS fecha_entrega_dda,
                            CONVERT(VARCHAR,fecha_entrega,103)+' '+ '12:00:00' AS  fecha_entrega_dda_tiem 
                        FROM DATASTEWARD.[dbo].[reporte_dda]
                        WHERE vin IN ({placeholders})
                        """

            lista_vin = self._ejecutar_in_por_bloques(sql_query, lista_vin)

            return {"exito": True, "data": lista_vin}

        except Exception as ex:

            return {"exito": False, "error": ex}

    def fn_consultar_destinatarios(self):
        """
        Consulta los destinatarios de correos electrónicos desde la base de datos.

        Retorna:
        --------
        dict: {'exito': True, 'data': destinatarios, 'error': None} o {'exito': False, 'data': None, 'error': ex}
        """
        try:
            query_info = f"""
                            SELECT CADEM03_VALOR
                            FROM CONEXION..[TADEM03_PARAMETROS]
                            WHERE CADEM03_DESCRIPCION LIKE'Email'
                        """

            self.__cursor.execute(query_info)

            destinatarios = self.__cursor.fetchall()

            return {"exito": True, "data": destinatarios, "error": None}
        except Exception as ex:
            return {"exito": False, "data": None, "error": ex}

    def fn_consulta_estado_dda(self, lista_vin):
        """
        Consulta el estado de entrega DDA para una lista de VINs.

        Parámetros:
        -----------
        lista_vin : list
            Lista de VINs a consultar.

        Retorna:
        --------
        dict: {'exito': True, 'data': res_lista_vin, 'error': None} o {'exito': False, 'data': None, 'error': ex}
        """
        try:
            sql_query_dda = """ SELECT vin FROM [DATASTEWARD].[dbo].[reporte_dda]
                                    WHERE vin IN ({placeholders})
                            """
            res_lista_vin = self._ejecutar_in_por_bloques(sql_query_dda, lista_vin)

            return {"exito": True, "data": res_lista_vin, "error": None}

        except Exception as ex:
            return {"exito": False, "data": None, "error": ex}

    def fn_insertar_vin_delta_cmdm(self, df_vin_no_dda):
        """
        Inserta los datos de un DataFrame en la tabla temporal delta_cmdm_file.

        Parámetros:
        -----------
        df_vin_no_dda : pandas.DataFrame
            DataFrame que contiene los datos a insertar.

        Retorna:
        --------
        dict: {'exito': True, 'error': None} o {'exito': False, 'error': e}
        """
        param = "(?"

        for i in range(len(df_vin_no_dda.columns)):
            if i != 0:
                if i != len(df_vin_no_dda.columns) - 1:
                    param += ",?"
                else:
                    param += ",?)"

        query_sql = f"INSERT INTO DATASTEWARD..delta_cmdm_file VALUES {param}"

        try:
            self._insertar_dataframe(query_sql, df_vin_no_dda)

            return {"exito": True, "error": None}

        except Exception as e:
            return {"exito": False, "error": e}

    def typeToSize(self, df):
        """
        Determina los tamaños de los tipos de datos en el DataFrame para la inserción en la base de datos.

        Parámetros:
        -----------
        df : pandas.DataFrame
            DataFrame que contiene los datos a insertar.

        Retorna:
        --------
        list
            Lista de tamaños de los tipos de datos.
        """
        try:
            types = df.dtypes.values.tolist()
            size = []

            # Exactamente una entrada por columna, en el mismo orden que el INSERT.
            # Antes la condición `i == ("O") or ("object") or ...` era siempre
            # verdadera y las columnas int/fecha/bool agregaban dos entradas.
            for i in types:
                if pd_types.is_bool_dtype(i):
                    size.append([pyodbc.SQL_INTEGER])
                elif pd_types.is_datetime64_any_dtype(i):
                    size.append([pyodbc.SQL_TYPE_DATE])
                else:
                    # object, enteros y decimales se envían como texto
                    size.append([(pyodbc.SQL_WVARCHAR, 255, 0)])

            return size
        except Exception as e:
            return None

    def fn_validar_vin_cmdm_dda(self):
        """
        Valida los VINs entregados en DDA y tipo de vehículo VP en la tabla delta_cmdm_file.

        Retorna:
        --------
        dict: {'exito': True, 'data': lista_cmdm} o {'exito': False, 'error': ex}
        """
        rango_consulta = config.RANGO_FECHA_CONSULTA
        lista_cmdm = []
        try:
            sql_query = f""" SELECT CMDM.*
                             FROM DATASTEWARD.[dbo].[delta_cmdm_file] AS CMDM
                                INNER JOIN DATASTEWARD.[dbo].[reporte_dda] AS DDA
                                    ON CMDM.SDI_VHCL_VIN = DDA.vin
                            WHERE CMDM.estado=0
                            AND CMDM.SDI_VHCL_VHCL_TYP_CD = 'VP'
                            AND DDA.fecha_entrega BETWEEN (CONVERT (DATE, GETDATE(){rango_consulta})) AND CONVERT(DATE, GETDATE())
                         """
            self.__cursor.execute(sql_query)
            lista_cmdm = self.__cursor.fetchall()

            return {"exito": True, "data": lista_cmdm}

        except Exception as ex:

            return {"exito": False, "error": ex}

    def fn_actu_estado_cmdm(self, lista_vin):
        """
        Actualiza el estado de los VINs en la tabla delta_cmdm_file.

        Parámetros:
        -----------
        lista_vin : list
            Lista de VINs a actualizar.

        Retorna:
        --------
        dict: {'exito': True} o {'exito': False, 'error': ex}
        """
        try:

            sql_query = """ UPDATE  DATASTEWARD.[dbo].[delta_cmdm_file]
                        SET estado=1
                        WHERE SDI_VHCL_VIN IN ({placeholders}) 
                        """
            self._ejecutar_in_por_bloques(sql_query, lista_vin, retorna_filas=False)
            return {"exito": True}
        except Exception as ex:
            return {"exito": False, "error": ex}

    def fn_reenvio_vin_cmdm(self):
        """
        Consulta los VINs que requieren reenvío en la tabla delta_cmdm_file.

        Retorna:
        --------
        dict: {'exito': True, 'data': lista_cmdm} o {'exito': False, 'error': ex}
        """
        lista_cmdm = []
        try:
            sql_query = f""" SELECT CMDM.*
                             FROM DATASTEWARD.[dbo].[delta_cmdm_file] AS CMDM
                                INNER JOIN DATASTEWARD.[dbo].[reenvio_encuestas_cmdm] AS RRE
                                    ON CMDM.SDI_VHCL_VIN = RRE.VIN
                            WHERE CMDM.estado=0
                            AND SDI_VHCL_VHCL_TYP_CD = 'VP'
                         """
            self.__cursor.execute(sql_query)
            lista_cmdm = self.__cursor.fetchall()

            return {"exito": True, "data": lista_cmdm}

        except Exception as ex:
            return {"exito": False, "error": ex}

    def fn_consulta_info_vin_email(self, lista_vin):
        """
        Consulta información detallada de los VINs para envío de correos.

        Parámetros:
        -----------
        lista_vin : list
            Lista de VINs a consultar.

        Retorna:
        --------
        dict: {'exito': True, 'data': res_lista_vin} o {'exito': False, 'error': ex}
        """
        # Validación para cuando la lista de VINs esté vacía, para evitar errores en la consulta SQL
        if not lista_vin:
            return {"exito": True, "data": []}
        try:
            sql_query_email = """SELECT VEH.NumIdeCli 'N° Identificación'
                                ,ISNULL (CLI.NOMCLI,'') AS 'Nombre Cliente'
                                ,ISNULL (CLI.APECLI,'') AS 'Apellido Cliente'
                                ,ISNULL (CLI.CORELECLI,'') AS 'Correo Extranet'
                                ,ISNULL (CLI.CELCLI,'') AS 'Celular Cliente'
                                ,VEH.NumVin  AS VIN
                                ,ISNULL (VEH.TipSer,'') AS 'Tipo Servicio'
                                ,ISNULL (SAL.Cod_Bir,'') AS 'Código BIR'
                                ,ISNULL (SAL.Nom_Sala,'') AS 'Concesionario'
                                ,CONVERT (DATE,VEH.FecEntVeh) AS 'Fecha de entrega Extranet'
                                ,ISNULL (VEH.MOTPED,'') AS 'Razón'
                                ,CASE WHEN (CLI.AutEnvioInfo = 0) THEN 'N'  
                                        WHEN (CLI.AutEnvioInfo = 1) THEN 'Y' 
                                        else 'no value'
                                        end as  Acuerdo_email,
                                    CASE 
                                        WHEN (CLI.AutEnvioInfo = 0) THEN 'N'  
                                        WHEN (CLI.AutEnvioInfo = 1) THEN 'Y' 
                                        else 'no value'
                                        end as  Acuerdo_cod_postal,
                                    CASE 
                                        WHEN (CLI.AutEnvioInfo = 0) THEN 'N'  
                                        WHEN (CLI.AutEnvioInfo = 1) THEN 'Y' 
                                        else 'no value'
                                        end as  Acuerdo_telefono,
                                    CASE 
                                        WHEN (CLI.AutEnvioInfo = 0) THEN 'N'  
                                        WHEN (CLI.AutEnvioInfo = 1) THEN 'Y' 
                                        else 'no value'
                                        end as  Acuerdo_SMS
                                ,CASE 
                                        WHEN (cli.NOMCLI LIKE '% SA' OR cli.NOMCLI LIKE '% S.A.' OR cli.NOMCLI LIKE '% SAS' OR cli.NOMCLI LIKE '% S.A.S' OR cli.NOMCLI LIKE '% S A' OR cli.NOMCLI LIKE '% S.A.S.' OR cli.NOMCLI LIKE '% LTDA' OR cli.NOMCLI LIKE 'COOPERATIVA%' OR cli.NOMCLI LIKE 'BANCO%' OR cli.NOMCLI LIKE 'BBVA%%' OR cli.NOMCLI LIKE 'CONSULTORES%' OR cli.NOMCLI LIKE 'TRANSPORTES%' OR cli.NOMCLI LIKE 'SUPERTIENDAS%' OR cli.NOMCLI LIKE 'DROGUERIAS%' OR cli.NOMCLI LIKE 'LEASING%' OR cli.NOMCLI LIKE 'TECNOLOGIA%' OR cli.NOMCLI LIKE 'INVERSORA%') then 'Empresa'
                                        WHEN (cli.APECLI LIKE '% SA' OR cli.APECLI LIKE '% S.A.' OR cli.APECLI LIKE '% SAS' OR cli.APECLI LIKE '% S.A.S' OR cli.APECLI LIKE '% S A' OR cli.APECLI LIKE '% S.A.S.' OR cli.APECLI LIKE '% LTDA' OR cli.APECLI LIKE 'COOPERATIVA%' OR cli.APECLI LIKE 'BANCO%' OR cli.APECLI LIKE 'BBVA%%' OR cli.APECLI LIKE 'CONSULTORES%' OR cli.APECLI LIKE 'TRANSPORTES%' OR cli.APECLI LIKE 'SUPERTIENDAS%' OR cli.APECLI LIKE 'DROGUERIAS%' OR cli.APECLI LIKE 'LEASING%' OR cli.APECLI  LIKE 'TECNOLOGIA%' OR cli.APECLI LIKE 'INVERSORA%') then 'Empresa'
                                        WHEN (cli.CODTIPPER = 1) THEN 'Persona Natural'  
                                        WHEN (cli.CODTIPPER = 2) THEN 'Persona Juridica' 
                                        else ''
                                        end as  TYPE_OF_CLIENT
                                    ,'' AS 'Describción Política'
                                    ,DDA.fecha_entrega
                            FROM SGS.dbo.VEH_Vehiculos VEH
                            INNER JOIN [SISC].[dbo].[GEN_CLIENTES] cli 
                                ON VEH.NumIdeCli = CLI.NUMIDECLI and veh.CODTIPIDE=cli.CodTipIde
                            LEFT JOIN CONEXION..[EXTT_Salas] AS SAL
                                ON SAL.ide_Sala = VEH.ide_Sala 
                            LEFT JOIN [DATASTEWARD].[dbo].[reporte_dda] AS DDA
                                ON VEH.NumVin = DDA.VIN
                            WHERE VEH.NumVin IN ({placeholders})
            """
            res_lista_vin = self._ejecutar_in_por_bloques(sql_query_email, lista_vin)

            return {"exito": True, "data": res_lista_vin}

        except Exception as ex:
            return {"exito": False, "error": ex}

    def fn_validar_vin_dda_publicos(self):
        """
        Valida los VINs de servicio público entregados en DDA.

        Retorna:
        --------
        dict: {'exito': True, 'data': lista_data_ser_publico} o {'exito': False, 'error': ex}
        """
        lista_data_ser_publico = []
        try:
            sql_query = f""" SELECT top 500 CMDM.SDI_VHCL_VIN
                             FROM DATASTEWARD.[dbo].[delta_cmdm_file] AS CMDM
                                INNER JOIN DATASTEWARD.[dbo].[reporte_dda] AS DDA
                                    ON CMDM.SDI_VHCL_VIN = DDA.vin
                            WHERE CMDM.estado=0
                            AND CMDM.SDI_VHCL_VHCL_TYP_CD <> 'VP'
                         """
            self.__cursor.execute(sql_query)
            lista_data_ser_publico = self.__cursor.fetchall()

            return {"exito": True, "data": lista_data_ser_publico}
        except Exception as ex:
            return {"exito": False, "error": ex}

    def fn_insertar_data_email_final(self, df_email_final):
        """
        Inserta los datos de un DataFrame en la tabla temporal historial_email.

        Parámetros:
        -----------
        df_email_final : pandas.DataFrame
            DataFrame que contiene los datos a insertar.

        Retorna:
        --------
        dict: {'exito': True, 'error': None} o {'exito': False, 'error': e}
        """
        param = ",".join(["?"] * len(df_email_final.columns))

        query_sql = f"""
            INSERT INTO DATASTEWARD..historial_email
            (
                NumeroIdentificacion,
                NombreCliente,
                ApellidoCliente,
                CorreoExtranet,
                CelularCliente,
                Vin,
                TipoServicio,
                CodigoBIR,
                Concesionario,
                FechaEntregaExtranet,
                RazonAcuerdoEmail,
                AcuerdoEmail,
                AcuerdoCodP,
                AcuerdoTelefono,
                AcuerdoSM,
                TipoPersona,
                DescripcionPolitica,
                FechaEntregaDDA,
                EntregaDDA,
                CambioDDA
            )
            VALUES ({param})
            """

        try:
            self._insertar_dataframe(query_sql, df_email_final)

            return {"exito": True, "error": None}
        except Exception as e:
            return {"exito": False, "error": e}
