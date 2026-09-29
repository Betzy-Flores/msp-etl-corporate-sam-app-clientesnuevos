"""
Módulo de extracción de datos del pipeline ETL MicroSIP.

Contiene 14 funciones de extracción que leen datos desde la base de datos
Firebird de MicroSIP y los devuelven como DataFrames de pandas listos para
la etapa de transformación.

Cada función:

* Abre su propia conexión a Firebird usando :class:`~database.FirebirdDB`.
* Ejecuta una sentencia SQL (con JOINs, CASE WHEN y subconsultas).
* Cierra la conexión inmediatamente después de la lectura.
* Devuelve un :class:`pandas.DataFrame` con los resultados.

Conjuntos de datos disponibles:

==================== ========================================================
Función              Dataset extraído
==================== ========================================================
extract_clientes_msp         Clientes/usuarios activos con datos demográficos
extract_modulos_msp          Catálogo de módulos/sistemas disponibles
extract_candados_msp         Licencias activas (renta ``r`` y propiedad ``N``)
extract_valor_modulo_msp     Precio por módulo, usuario y tipo de licencia
extract_suscripciones        Suscripciones con forma de pago y frecuencia
extract_mov_suscripciones    Movimientos de renta (activación, renovación, etc.)
extract_partners             Distribuidores con ciudad, estado y regional
extract_consultores          Consultores (Titulares y CN) por distribuidor
extract_pedidos              Pedidos de sistemas con estatus y tipo
extract_pedidos_det          Detalle de transacciones dentro de un pedido
extract_cancelaciones        Historial de cancelaciones con antigüedad
extract_modulos_suscripciones Módulos contratados por movimiento de renta
extract_detalle_clientes_suscripciones KPIs de actividad por suscripción
extract_mov_candados         Movimientos físicos y remotos de candados
==================== ========================================================

Autor: Josué Alejandro Ruiz Chimal
Fecha de creación: 2024-09-03
Versión: 1.0.0
"""

from database import FirebirdDB
import pandas as pd


def extract_clientes_msp() -> pd.DataFrame:
    """Extrae el maestro de clientes de MicroSIP.

    Realiza un ``SELECT DISTINCT`` sobre la tabla ``USUARIOS`` con sus
    catálogos relacionados (ciudad, estado, giro, ramo) y calcula la
    ``REGIONAL`` usando una CTE recursiva que sube por la jerarquía de
    distribuidores hasta encontrar el nodo raíz con ``REGIONAL_MATRIZ = 'S'``.

    Returns:
        pd.DataFrame: DataFrame con las columnas:

        - ``USUARIO_ID``: Identificador único del cliente.
        - ``DISTRIBUIDOR_ID``: Distribuidor al que pertenece.
        - ``CLIENTE``: Razón social del cliente.
        - ``NOMBRE_COMERCIAL``: Nombre comercial.
        - ``TELEFONO``: Teléfono principal.
        - ``EMAIL``: Correo electrónico.
        - ``RFC``: RFC del cliente.
        - ``CODIGO_POSTAL``: Código postal.
        - ``CONTACTO``: Nombre del contacto.
        - ``ESTATUS_USUARIO``: ``'Activo'`` | ``'Baja'``.
        - ``CIUDAD``: Ciudad del cliente.
        - ``ESTADO``: Estado de la República.
        - ``GIRO``: Giro de negocio.
        - ``RAMO``: Ramo de actividad.
        - ``REGIONAL``: Regional del distribuidor raíz en la jerarquía.
        - ``FECHA_HORA_CREACION``: Fecha y hora de alta del cliente.
        - ``FECHA_HORA_BAJA``: Fecha y hora de baja (si aplica).
        - ``DESCUENTO_ESPECIAL``: Porcentaje de descuento especial.
    """
    sql = """ SELECT DISTINCT
    u.USUARIO_ID,
    d.DISTRIBUIDOR_ID,
    u.NOMBRE AS CLIENTE,
    u.NOMBRE_COMERCIAL,
    u.TELEFONO1 AS TELEFONO,
    u.EMAIL,
    u.RFC,
    u.CODIGO_POSTAL,
    u.CONTACTO,
    CASE u.ESTATUS
        WHEN 'A' THEN 'Activo'
        WHEN 'B' THEN 'Baja'
    END AS ESTATUS_USUARIO,
    ciu.NOMBRE AS CIUDAD,
    e.NOMBRE AS ESTADO,
    g.nombre AS GIRO,
    r.nombre AS RAMO,
    CASE
        WHEN d.DISTRIBUIDOR_PADRE_ID IS NOT NULL THEN
            (SELECT FIRST 1 Nombre
                FROM (
                    WITH RECURSIVE Padres AS (
                        SELECT 1 AS CONTADOR, Distribuidor_ID, Distribuidor_padre_id, REGIONAL_MATRIZ, Tipo
                        FROM Distribuidores
                        WHERE DISTRIBUIDOR_ID IN (D.distribuidor_id)
                    UNION ALL
                        SELECT FIRST 1 Contador + 1, Dr.Distribuidor_id, Dr.Distribuidor_padre_id, Dr.REGIONAL_MATRIZ, Dr.Tipo
                        FROM Distribuidores Dr
                        JOIN Padres P ON Dr.DISTRIBUIDOR_ID = P.DISTRIBUIDOR_PADRE_ID
                        WHERE P.regional_matriz IN ('N') AND P.Tipo NOT IN ('R')
                    )
                    SELECT P.Contador, Ds.DISTRIBUIDOR_ID, Ds.Nombre, Ds.REGIONAL_MATRIZ, Ds.Tipo
                    FROM Distribuidores Ds
                    JOIN Padres P ON Ds.DISTRIBUIDOR_ID = P.DISTRIBUIDOR_ID
                    ORDER BY Contador DESC
                ) T )
        ELSE ''
    END AS REGIONAL,
    u.FECHA_HORA_CREACION,
    u.FECHA_HORA_BAJA,
    u.DESCUENTO_ESPECIAL
FROM
    USUARIOS u
JOIN DISTRIBUIDORES AS d ON u.DISTRIBUIDOR_ID = d.DISTRIBUIDOR_ID
JOIN CIUDADES ciu ON u.CIUDAD_ID = ciu.CIUDAD_ID
JOIN ESTADOS e ON ciu.ESTADO_ID = e.ESTADO_ID
JOIN GIROS g ON u.GIRO_ID = g.GIRO_ID
JOIN RAMOS r ON u.RAMO_ID = r.RAMO_ID
LEFT JOIN SUSCRIPCIONES s ON u.USUARIO_ID = s.USUARIO_ID """

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query(sql)
    db.close()

    df_clientes = pd.DataFrame(result, columns=column_names)
    return df_clientes


def extract_modulos_msp() -> pd.DataFrame:
    """Extrae el catálogo de módulos/sistemas disponibles en MicroSIP.

    Obtiene los sistemas que tienen al menos un valor registrado en
    ``VALORES_SISTEMAS`` para asegurar que el módulo está activo y con precio.

    Returns:
        pd.DataFrame: DataFrame con las columnas:

        - ``SISTEMA_ID``: Identificador del sistema/módulo.
        - ``MODULO``: Nombre descriptivo del módulo.
        - ``CLAVE_SIS``: Clave corta del sistema.
    """
    sql = """ SELECT s.SISTEMA_ID, s.NOMBRE AS MODULO, s.CLAVE_SIS
                FROM SISTEMAS s
                JOIN VALORES_SISTEMAS Val ON s.SISTEMA_ID = Val.SISTEMA_ID  """

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query(sql)
    db.close()

    df_modulos = pd.DataFrame(result, columns=column_names)
    return df_modulos


def extract_candados_msp() -> pd.DataFrame:
    """Extrae las licencias (candados) activas de renta y de propiedad.

    La consulta es un ``UNION ALL`` de dos conjuntos:

    * **Renta** (``c.USO = 'r'``): Candados con suscripción activa.
    * **Propiedad** (``c.USO = 'N'``): Candados activos sin suscripción.

    Returns:
        pd.DataFrame: DataFrame con las columnas:

        - ``CANDADO_ID``: Identificador del candado.
        - ``USUARIO_ID``: Usuario propietario.
        - ``TIPO_CANDADO``: Nombre del tipo de candado.
        - ``CAPACIDAD_MAX``: Capacidad máxima de usuarios del tipo.
        - ``TipoLicencia``: Nombre del tipo de licencia.
        - ``ESTATUS_CANDADO``: Estado físico (Normal, En stock, Robado, etc.).
        - ``ESTATUS_ACTIVACION``: Estado lógico (Temporal Físico, Temporal Cloud, Activado).
        - ``ACTIVO``: ``'Si'`` | ``'No'``.
        - ``USO_CANDADO``: ``'Evaluación'`` | ``'Tradicional'`` | ``'Renta'``.
        - ``VersionSysMSP``: Alias de versión del sistema MicroSIP.
        - ``ES_APOYO``: Indica si el candado es de apoyo.
        - ``FECHA_HORA_CREACION``: Fecha y hora de creación del candado.
        - ``FECHA_EXPIRACION``: Fecha de vencimiento (si aplica).
    """
    sql = """ SELECT c.CANDADO_ID, u.USUARIO_ID,
tc.NOMBRE AS TIPO_CANDADO, tc.CAPACIDAD_MAX, tcl.Nombre AS TipoLicencia,
CASE c.ESTATUS
    WHEN 'N' THEN 'Normal' WHEN 'S' THEN 'En stock'
    WHEN 'R' THEN 'Robado' WHEN 'P' THEN 'Pendiente de recibir'
    WHEN 'U' THEN 'Reutilizable' WHEN 'D' THEN 'Desechado'
END ESTATUS_CANDADO,
CASE
    WHEN c.CANDADO_ID LIKE 'F%' THEN 'Temporal Físico'
    WHEN c.CANDADO_ID LIKE 'C%' THEN 'Temporal Cloud'
    ELSE 'Activado'
END ESTATUS_ACTIVACION,
CASE c.ACTIVO
    WHEN 'S' THEN 'Si'
    WHEN 'N' THEN 'No'
END ACTIVO,
CASE c.USO
    WHEN 'E' THEN 'Evaluación'
    WHEN 'N' THEN 'Tradicional'
    WHEN 'r' THEN 'Renta'
END  USO_CANDADO,
COALESCE (vs.Version_sis_alias, 2000) AS VersionSysMSP,
CASE c.ES_APOYO
    WHEN TRUE THEN 'Si'
    WHEN FALSE THEN 'No'
END ES_APOYO,
c.FECHA_HORA_CREACION, c.FECHA_EXPIRACION
FROM USUARIOS U
JOIN CANDADOS C ON (U.USUARIO_ID = C.USUARIO_ID AND C.USO = 'r')
LEFT JOIN SUSCRIPCIONES SU ON SU.CANDADO_ID = C.CANDADO_ID
JOIN CANDADOS_DET CD ON (C.CANDADO_ID = CD.CANDADO_ID)
JOIN TIPOS_CANDADOS tc ON C.TIPO_CANDADO_ID = tc.TIPO_CANDADO_ID
JOIN VERSIONES_SIS VS ON (CD.VERSION_SIS_ID = VS.VERSION_SIS_ID)
JOIN SISTEMAS S ON (VS.SISTEMA_ID = S.SISTEMA_ID) AND S.ACTIVO = 'S'
JOIN TIPOS_LICENCIAS tcl ON (CD.TIPO_LICENCIA_ID = tcl.TIPO_LICENCIA_ID)
WHERE  U.ESTATUS = 'A'
AND  SU.ESTATUS = 'A'
UNION ALL
SELECT c.CANDADO_ID, u.USUARIO_ID,
tc.NOMBRE AS TIPO_CANDADO, tc.CAPACIDAD_MAX, tcl.Nombre AS TipoLicencia,
CASE c.ESTATUS
    WHEN 'N' THEN 'Normal' WHEN 'S' THEN 'En stock'
    WHEN 'R' THEN 'Robado' WHEN 'P' THEN 'Pendiente de recibir'
    WHEN 'U' THEN 'Reutilizable' WHEN 'D' THEN 'Desechado'
END ESTATUS_CANDADO,
CASE
    WHEN c.CANDADO_ID LIKE 'F%' THEN 'Temporal Físico'
    WHEN c.CANDADO_ID LIKE 'C%' THEN 'Temporal Cloud'
    ELSE 'Activado'
END ESTATUS_ACTIVACION,
CASE c.ACTIVO
    WHEN 'S' THEN 'Si'
    WHEN 'N' THEN 'No'
END ACTIVO,
CASE c.USO
    WHEN 'E' THEN 'Evaluación'
    WHEN 'N' THEN 'Tradicional'
    WHEN 'r' THEN 'Renta'
END  USO_CANDADO,
COALESCE (vs.Version_sis_alias, 2000) AS VersionSysMSP,
CASE c.ES_APOYO
    WHEN TRUE THEN 'Si'
    WHEN FALSE THEN 'No'
END ES_APOYO,
c.FECHA_HORA_CREACION, c.FECHA_EXPIRACION
FROM USUARIOS U
JOIN CANDADOS C ON (U.USUARIO_ID = C.USUARIO_ID AND C.USO = 'N' AND C.ACTIVO = 'S')
JOIN CANDADOS_DET CD ON (C.CANDADO_ID = CD.CANDADO_ID)
JOIN TIPOS_CANDADOS tc ON C.TIPO_CANDADO_ID = tc.TIPO_CANDADO_ID
JOIN VERSIONES_SIS VS ON (CD.VERSION_SIS_ID = VS.VERSION_SIS_ID)
JOIN SISTEMAS S ON (VS.SISTEMA_ID = S.SISTEMA_ID) AND S.ACTIVO = 'S'
JOIN TIPOS_LICENCIAS tcl ON (CD.TIPO_LICENCIA_ID = tcl.TIPO_LICENCIA_ID)
WHERE  U.ESTATUS = 'A' """

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query(sql)
    db.close()

    df_candados = pd.DataFrame(result, columns=column_names)
    return df_candados


def extract_valor_modulo_msp() -> pd.DataFrame:
    """Extrae el precio de cada módulo por usuario y tipo de licencia.

    Calcula el valor del módulo (``ValorModulo``) seleccionando el precio
    correspondiente al tipo de licencia del candado (Básico, RL, RP, RO, RC)
    multiplicado por 1 000.

    Returns:
        pd.DataFrame: DataFrame con las columnas:

        - ``USUARIO_ID``: Identificador del usuario.
        - ``CANDADO_ID``: Identificador del candado.
        - ``USO_CANDADO``: ``'Evaluación'`` | ``'Tradicional'`` | ``'Renta'``.
        - ``SISTEMA_ID``: Identificador del sistema/módulo.
        - ``TIPOLICENCIA``: Nombre del tipo de licencia.
        - ``NUMUSUARIOS``: Número de usuarios de la licencia.
        - ``ValorModulo``: Precio del módulo en la licencia correspondiente
          (en pesos, escala ×1 000).

    Nota:
        El ``CAST(... AS NUMERIC(18,7))`` sobre el producto es obligatorio desde
        la migración a Firebird 5. Las columnas ``VALOR_*`` son ``NUMERIC(18,6)``
        y, a partir de Firebird 4, el resultado de multiplicarlas por ``1000.0``
        excede los 18 dígitos de precisión, por lo que el motor lo promueve a
        ``INT128``. El driver ``fdb`` usa la API legacy (hasta Firebird 3) y no
        sabe describir ese tipo, fallando con ``SQLCODE -804 (Incorrect values
        within SQLDA structure)``. El ``CAST`` fija el tipo en el rango legacy y
        reproduce exactamente la escala que devolvía Firebird 3.
    """
    sql = """ SELECT u.USUARIO_ID, c.CANDADO_ID,
CASE c.USO
    WHEN 'E' THEN 'Evaluación'
    WHEN 'N' THEN 'Tradicional'
    WHEN 'r' THEN 'Renta'
END  USO_CANDADO,
s.SISTEMA_ID, tcl.NOMBRE AS TIPOLICENCIA,
tcl.NUM_USUARIOS AS NUMUSUARIOS,
CAST((CASE tcl.TIPO_LICENCIA_ID
        WHEN 4 THEN Val.Valor_B
        WHEN 5 THEN Val.VALOR_RL
        WHEN 6 THEN Val.VALOR_RP
        WHEN 14023798 THEN Val.VALOR_RO
        ELSE Val.VALOR_RC
    END) * 1000.0 AS NUMERIC(18,7)) ValorModulo,
s.NOMBRE AS MODULO,
vs.VERSION_SIS_ALIAS AS VERSION_SIS
FROM USUARIOS u
JOIN Candados C ON U.Usuario_id = C.USUARIO_ID
JOIN CANDADOS_DET cd ON C.CANDADO_ID = cd.CANDADO_ID
JOIN VERSIONES_SIS vs ON cd.VERSION_SIS_ID = vs.VERSION_SIS_ID
JOIN TIPOS_licencias tcl ON cd.TIPO_LICENCIA_ID = tcl.TIPO_LICENCIA_ID
JOIN SISTEMAS s ON vs.SISTEMA_ID = s.SISTEMA_ID
JOIN VALORES_SISTEMAS Val ON s.SISTEMA_ID = Val.SISTEMA_ID
WHERE u.ESTATUS = 'A' """

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query(sql)
    db.close()

    df_valor_modulo = pd.DataFrame(result, columns=column_names)
    return df_valor_modulo


def extract_suscripciones() -> pd.DataFrame:
    """Extrae todas las suscripciones registradas con su estatus y forma de pago.

    Incluye el importe vigente (último movimiento de renta), la política de
    descuento aplicada y la frecuencia de pago.

    **Política de descuento.** Origen eliminó ``SUSCRIPCIONES.POLITICA_DSCTOS_ID``
    entre el 21 y el 22 de septiembre de 2026 y movió la relación a la tabla
    puente ``POLS_DSCTOS_SUSCRIPCIONES``, lo que tumbaba la corrida diaria con
    ``SQLCODE -206 · Column unknown · S.POLITICA_DSCTOS_ID``. El join directo se
    sustituye por dos ``LEFT JOIN`` encadenados a través de esa tabla.

    Se eligió el join y no una subconsulta escalar a propósito: nada en la tabla
    puente impide dos vigencias por suscripción — el único trigger solo genera el
    Id — y ``FECHA_INI`` está en ``NULL`` en las 570 filas migradas, así que hoy
    no hay forma de ordenar por vigencia. Si llegara a haber duplicados, es
    preferible que el ETL se detenga a que publique en silencio una política
    elegida por un criterio que nadie ha definido.

    Returns:
        pd.DataFrame: DataFrame con las columnas:

        - ``SUSCRIPCION_ID``: Identificador de la suscripción.
        - ``USUARIO_ID``: Usuario al que pertenece.
        - ``CANDADO_ID``: Candado asociado.
        - ``USO_SOLO_PRUEBA``: ``'Si'`` | ``'No'``.
        - ``FECHA_ACTIVACION``: Fecha de activación.
        - ``TIPO_SUSCRIPCION``: Tipo (Grupos, Facturador en Línea, Módulos, etc.).
        - ``ESTATUS_SUSCRIPCION``: Activa | Pendiente de activación | Finiquitada | Cancelada.
        - ``PORCENTAJE_DESCUENTO``: Porcentaje de descuento de la política aplicada.
        - ``POLITICA_APLICADA``: Nombre de la política de descuento.
        - ``IMPORTE_SUSCRIPCION``: Importe del último movimiento de renta.
        - ``FORMA_PAGO``: Tarjeta | Spei | OXXO | No registrado.
        - ``FRECUENCIA``: Mensual | Semestral | Anual | Sin frecuencia.
        - ``FECHA_INI``: Fecha de inicio del periodo vigente.
        - ``FECHA_FIN``: Fecha de fin del periodo vigente.
    """
    sql = """ SELECT s.SUSCRIPCION_ID, s.USUARIO_ID, s.CANDADO_ID,
CASE s.USO_SOLO_PRUEBA
    WHEN TRUE THEN 'Si' WHEN FALSE THEN 'No' END USO_SOLO_PRUEBA,
s.FECHA_ACTIVACION,
CASE s.TIPO_SUSCRIPCION
    WHEN 'AS' THEN 'Grupos'
    WHEN 'FL' THEN 'Facturador en Línea'
    WHEN 'SI' THEN 'Módulos'
    WHEN 'SS' THEN 'SICS'
    WHEN 'SY' THEN 'Servicios de integración de movimientos bancarios'
    WHEN 'EV' THEN 'Microsip Go'
    WHEN 'IV' THEN 'Microsip Server'
    ELSE s.TIPO_SUSCRIPCION END TIPO_SUSCRIPCION,
CASE WHEN s.ESTATUS = 'A' THEN 'Activa'
    WHEN s.ESTATUS = 'P' THEN 'Pendiente de activación'
    WHEN s.ESTATUS = 'F' THEN 'Finiquitada'
    WHEN s.ESTATUS = 'C' THEN 'Cancelada' END AS ESTATUS_SUSCRIPCION,
 COALESCE (pdr.PORCENTAJE_DSCTO, 0.0) AS PORCENTAJE_DESCUENTO,
 pdr.NOMBRE AS POLITICA_APLICADA,
CASE WHEN (SELECT FIRST 1 mr.IMPORTE FROM MOVTOS_RENTA mr
    WHERE mr.SUSCRIPCION_ID = s.SUSCRIPCION_ID
    ORDER BY mr.FECHA DESC, mr.MOVTO_RENTA_ID DESC) IS NOT NULL
THEN (SELECT FIRST 1 mr.IMPORTE FROM MOVTOS_RENTA mr
    WHERE mr.SUSCRIPCION_ID = s.SUSCRIPCION_ID
    ORDER BY mr.FECHA DESC, mr.MOVTO_RENTA_ID DESC) ELSE 0 END AS IMPORTE_SUSCRIPCION,
CASE s.TIPO_FORMA_PAGO
    WHEN 'T' THEN 'Tarjeta' WHEN 'S' THEN 'Spei' WHEN 'O' THEN 'OXXO' ELSE 'No registrado' END FORMA_PAGO,
CASE s.NUM_MESES
    WHEN 1 THEN 'Mensual'
    WHEN 6 THEN 'Semestral'
    WHEN 12 THEN 'Anual'
    ELSE 'Sin frecuencia' END FRECUENCIA,
s.FECHA_INI, s.FECHA_FIN
FROM SUSCRIPCIONES s
JOIN USUARIOS u ON u.USUARIO_ID = s.USUARIO_ID
JOIN DISTRIBUIDORES C ON C.DISTRIBUIDOR_ID = u.DISTRIBUIDOR_ID
LEFT OUTER JOIN POLS_DSCTOS_SUSCRIPCIONES pds ON pds.SUSCRIPCION_ID = s.SUSCRIPCION_ID
LEFT OUTER JOIN POLITICAS_DSCTOS_RENTAS pdr ON pdr.POLITICA_DSCTOS_ID = pds.POLITICA_DSCTOS_ID """

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query(sql)
    db.close()

    df_suscripciones = pd.DataFrame(result, columns=column_names)
    return df_suscripciones


def extract_mov_suscripciones() -> pd.DataFrame:
    """Extrae todos los movimientos de renta (MOVTOS_RENTA).

    Incluye el tipo de movimiento (Activación, Cancelación, Incremento,
    Renovación, Reactivación), el estatus de conciliación calculado como
    combinación de ``ESTATUS_MOVTO`` × ``ESTATUS_PROCESO``, y los días de
    gracia restantes cuando el periodo vigente está vencido entre 1 y 7 días.

    Returns:
        pd.DataFrame: DataFrame con las columnas principales:

        - ``MOVTO_RENTA_ID``: Identificador del movimiento.
        - ``SUSCRIPCION_ID``: Suscripción a la que pertenece.
        - ``FECHA_MOVTO``: Fecha del movimiento.
        - ``FECHA_COBRO``: Fecha efectiva de cobro.
        - ``FECHA_INI``, ``FECHA_FIN``: Periodo cubierto.
        - ``FOLIO_CONEKTA``: ID de cobro en pasarela Conekta.
        - ``DIAS_GRACIA``: Días de gracia restantes (0 si no aplica).
        - ``TIPO_MOVIMIENTO``: Activación | Cancelación | Incremento |
          Renovación | Reactivación.
        - ``IMPORTE``: Importe del movimiento.
        - ``ESTATUS_MOVTO``: Completado | Cancelado | En Proceso.
        - ``ESTATUS_PROCESO``: Totalmente aplicado | Factura Generada |
          Aún no procesado.
        - ``ESTATUS_CONCILIACION``: Estado consolidado del cobro (Conciliado,
          Devolución, No procesado, etc.).
        - ``MOTIVO_RECHAZO_COBRO``: Motivo si el cobro fue rechazado.
        - ``MOVTO_RENTA_AGRUPADOR_ID``: ID del movimiento agrupador (si aplica).
        - ``FACTURA_MSP_FOLIO``: Folio de factura MicroSIP.
        - ``DESCUENTO_ESPECIAL``: Indicador de descuento especial aplicado.
    """
    sql = """SELECT
    MREN.MOVTO_RENTA_ID,
    MREN.SUSCRIPCION_ID,
    MREN."FECHA" AS FECHA_MOVTO,
    MREN.FECHA_COBRO,
    MREN.FECHA_INI,
    MREN.FECHA_FIN,
    MREN.ID_COBRO AS FOLIO_CONEKTA,
    CASE
        WHEN DATEDIFF(DAY, MREN.FECHA_FIN, CURRENT_DATE) BETWEEN 1 AND 7
        AND
             NOT EXISTS (
                SELECT 1
                FROM MOVTOS_RENTA MREN
                WHERE MREN.SUSCRIPCION_ID = SUSC.SUSCRIPCION_ID
                  AND MREN."FECHA" BETWEEN MREN.FECHA_FIN AND CURRENT_DATE
             )
        THEN DATEDIFF(DAY, MREN.FECHA_FIN, CURRENT_DATE)
        ELSE 0
    END AS DIAS_GRACIA,
    CASE MREN.TIPO
        WHEN 'A' THEN 'Activación'
        WHEN 'C' THEN 'Cancelación'
        WHEN 'I' THEN 'Incremento'
        WHEN 'R' THEN 'Renovación'
        WHEN 'S' THEN 'Reactivación'
    ELSE MREN.TIPO END TIPO_MOVIMIENTO,
    MREN.IMPORTE,
    CASE MREN.ESTATUS_MOVTO
        WHEN 'A' THEN 'Completado'
        WHEN 'C' THEN 'Cancelado'
        WHEN 'P' THEN 'En Proceso'
        ELSE MREN.ESTATUS_MOVTO
    END AS ESTATUS_MOVTO,
    CASE MREN.ESTATUS_PROCESO
        WHEN 'A' THEN 'Totalmente aplicado'
        WHEN 'F' THEN 'Factura Generada'
        WHEN 'N' THEN 'Aún no procesado'
        ELSE MREN.ESTATUS_PROCESO
    END AS ESTATUS_PROCESO,
    CASE
        WHEN MREN.ESTATUS_MOVTO = 'P' AND MREN.ESTATUS_PROCESO = 'N' THEN 'No procesado'
        WHEN MREN.ESTATUS_MOVTO = 'P' AND MREN.ESTATUS_PROCESO = 'C' THEN 'No actualizado'
        WHEN MREN.ESTATUS_MOVTO = 'P' AND MREN.ESTATUS_PROCESO = 'U' THEN 'No facturado'
        WHEN MREN.ESTATUS_MOVTO = 'P' AND MREN.ESTATUS_PROCESO = 'F' THEN 'No timbrado'
        WHEN MREN.ESTATUS_MOVTO = 'P' AND MREN.ESTATUS_PROCESO = 'T' THEN 'Factura no enviada'
        WHEN MREN.ESTATUS_MOVTO = 'A' AND MREN.ESTATUS_PROCESO = 'A' THEN 'Conciliado'
        WHEN MREN.ESTATUS_MOVTO = 'C' AND MREN.ESTATUS_PROCESO = 'A' THEN 'Devolución'
        WHEN MREN.ESTATUS_MOVTO = 'A' AND MREN.ESTATUS_PROCESO = 'N' THEN 'No procesado'
    END AS ESTATUS_CONCILIACION,
    MREN.MOTIVO_RECHAZO_COBRO,
    MREN.MOVTO_RENTA_AGRUPADOR_ID,
    MREN.FACTURA_MSP_FOLIO,
    MREN.DESCUENTO_ESPECIAL,
    -- Formas de pago:
CASE MREN.TIPO_FORMA_PAGO
	WHEN 'T' THEN 'Tarjeta' WHEN 'S' THEN 'Spei' WHEN 'O' THEN 'OXXO' ELSE 'No registrado' END FORMA_PAGO,
--Referencia de pago
MREN.REFERENCIA_PAGO,
--Tarjeta ID de pago
MREN.TARJETA_ID,
-- Vigencia de pago
MREN.VIGENCIA_REFERENCIA_PAGO 
FROM
    MOVTOS_RENTA MREN
JOIN
    SUSCRIPCIONES SUSC ON MREN.SUSCRIPCION_ID = SUSC.SUSCRIPCION_ID  """

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query(sql)
    db.close()

    df_movs_suscripciones = pd.DataFrame(result, columns=column_names)
    return df_movs_suscripciones


def extract_partners() -> pd.DataFrame:
    """Extrae el catálogo de distribuidores (partners) con su ubicación y regional.

    La ``REGIONAL`` se obtiene mediante la misma CTE recursiva incluye lógica de Padres que se utiliza en
    :func:`extract_clientes_msp`: sube la jerarquía de distribuidores hasta
    el nodo raíz cuya ``REGIONAL_MATRIZ`` no sea ``'N'``.

    Returns:
        pd.DataFrame: DataFrame con las columnas:

        - ``DISTRIBUIDOR_ID``: Identificador del distribuidor.
        - ``PARTNER``: Nombre del distribuidor/partner.
        - ``CIUDAD_PARTNER``: Ciudad donde opera.
        - ``ESTADO``: Estado de la República.
        - ``REGIONAL``: Regional del nodo raíz de la jerarquía.
        - ``ALTA_SAC``: Fecha y hora de alta del distribuidor en el sistema.
    """
    sql = """ SELECT d.DISTRIBUIDOR_ID,
d.NOMBRE AS PARTNER,
ciu.NOMBRE AS CIUDAD_PARTNER,
e.NOMBRE AS ESTADO,
CASE WHEN d.DISTRIBUIDOR_PADRE_ID IS NOT null then 
    (SELECT FIRST 1 Nombre
    FROM (
    WITH RECURSIVE Padres AS (
    SELECT 1 AS CONTADOR, Distribuidor_ID, Distribuidor_padre_id, REGIONAL_MATRIZ, Tipo 
    FROM Distribuidores 
    WHERE DISTRIBUIDOR_ID IN (D.distribuidor_id)

    UNION ALL 

    SELECT FIRST 1 Contador + 1, Dr.Distribuidor_id, Dr.Distribuidor_padre_id, Dr.REGIONAL_MATRIZ, Dr.Tipo
    FROM Distribuidores Dr
    JOIN Padres P ON Dr.DISTRIBUIDOR_ID = P.DISTRIBUIDOR_PADRE_ID 
    WHERE P.regional_matriz IN ('N')  and P.Tipo NOT IN ('R')
    )
    SELECT P.Contador, Ds.DISTRIBUIDOR_ID, Ds.Nombre, Ds.REGIONAL_MATRIZ, Ds.Tipo
    FROM Distribuidores Ds
    JOIN Padres P ON Ds.DISTRIBUIDOR_ID  = P.DISTRIBUIDOR_ID
    ORDER BY Contador DESC
    ) T ) ELSE '' END REGIONAL,
d.FECHA_HORA_CREACION AS ALTA_SAC
FROM DISTRIBUIDORES d
JOIN CIUDADES ciu ON d.CIUDAD_ID = ciu.CIUDAD_ID
JOIN ESTADOS e ON ciu.ESTADO_ID = e.ESTADO_ID;  """

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query(sql)
    db.close()

    df_partners = pd.DataFrame(result, columns=column_names)
    return df_partners


def extract_consultores() -> pd.DataFrame:
    """Extrae los consultores (Titulares e CN) asociados a cada distribuidor.

    Filtra únicamente los colaboradores con rol ``'CN'`` (Consultor) o
    ``'TI'`` (Titular) que tengan nombre y apellidos registrados.

    Returns:
        pd.DataFrame: DataFrame con las columnas:

        - ``COLABORADOR_DISTRIB_ID``: Identificador del colaborador.
        - ``DISTRIBUIDOR_ID``: Distribuidor al que pertenece.
        - ``PIN``: Número PIN del consultor.
        - ``ESTATUS_PIN``: Estado del PIN (``'A'`` Activo, ``'I'`` Inactivo, ``'B'`` Baja).
        - ``CONSULTOR``: Nombre completo (nombre + apellido paterno + apellido materno).
        - ``CIUDAD``: Ciudad del distribuidor.
        - ``ESTADO``: Estado de la República del distribuidor.
        - ``ROL``: Nombre del rol (Titular o Consultor).
    """
    sql = """ SELECT
    cd.COLABORADOR_DISTRIB_ID,
    cd.DISTRIBUIDOR_ID,
    cd.PIN,
    cd.ESTATUS_PIN,
    trim(cd.NOMBRE) || ' ' || trim(cd.APELLIDO_PATERNO) || ' ' || trim(cd.APELLIDO_MATERNO) AS Consultor,
    ciu.NOMBRE AS CIUDAD,
    e.NOMBRE AS ESTADO,
    rcd.NOMBRE AS rol
FROM
    COLABORADORES_DISTRIB cd
JOIN
    DISTRIBUIDORES d ON cd.DISTRIBUIDOR_ID = d.DISTRIBUIDOR_ID
JOIN
    ROLES_COLABORADORES_DISTRIB rcd ON rcd.ROL_COLABORADORES_ID = cd.ROL_COLABORADORES_ID
JOIN
    CIUDADES ciu ON d.CIUDAD_ID = ciu.CIUDAD_ID
JOIN
    ESTADOS e ON ciu.ESTADO_ID = e.ESTADO_ID
WHERE
    (rcd.ID_INTERNO = 'CN' OR rcd.ID_INTERNO = 'TI')
    AND
    cd.NOMBRE IS NOT NULL
    AND
    cd.APELLIDO_PATERNO IS NOT NULL
    AND
    cd.APELLIDO_MATERNO IS NOT NULL  """

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query(sql)
    db.close()

    df_consultores = pd.DataFrame(result, columns=column_names)
    return df_consultores


def extract_pedidos() -> pd.DataFrame:
    """Extrae los pedidos de sistemas con su estatus y tipo de pedido.

    Realiza un ``LEFT JOIN`` entre ``USUARIOS`` y ``PEDIDOS`` para incluir
    también usuarios sin pedidos registrados.

    Returns:
        pd.DataFrame: DataFrame con las columnas:

        - ``PEDIDO_ID``: Identificador del pedido.
        - ``USUARIO_ID``: Usuario que realizó el pedido.
        - ``DISTRIB_ELABORO_ID``: Distribuidor que elaboró el pedido.
        - ``FOLIO_DOCTO_VE``: Folio del documento de venta.
        - ``DISTRIB_REVISANDO_ID``: Distribuidor que está revisando el pedido.
        - ``ESTATUS_PEDIDO``: En revisión | Surtido | Rechazado | Cancelado |
          En revisión de crédito | En revisión de descuento.
        - ``TIPO_PEDIDO``: Sistemas | Servicio de sincronización | etc.
        - ``USO_CANDADO``: Evaluación | Tradicional | Renta.
        - ``ORDEN_COMPRA``: Número de orden de compra del cliente.
        - ``FECHA_HORA_CREACION``: Fecha y hora de creación.
        - ``FECHA_HORA_ULT_MODIF``: Fecha y hora de última modificación.
        - ``DESCUENTO_ESPECIAL``: Indicador de descuento especial.
    """
    sql = """ SELECT P.PEDIDO_ID, u.USUARIO_ID, P.DISTRIB_ELABORO_ID, p.FOLIO_DOCTO_VE, P.DISTRIB_REVISANDO_ID,
CASE p.ESTATUS
    WHEN 'R' THEN 'En revisión' WHEN 'S' THEN 'Surtido'
    WHEN 'X' THEN 'Rechazado' WHEN 'C' THEN 'Cancelado'
    WHEN 'E' THEN 'En revisión de crédito' WHEN 'D' THEN 'En revisión de descuento'
END ESTATUS_PEDIDO,
CASE p.TIPO_PEDIDO
    WHEN 'SI' THEN 'Sistemas' WHEN 'SS' THEN 'Servicio de sincronización de sucursales'
    WHEN 'SY' THEN 'Descarga de estados de cuenta de Syncfy' WHEN 'FL' THEN 'Facturación en línea'
    WHEN 'SS' THEN 'SICS'
END TIPO_PEDIDO,
CASE c.USO
    WHEN 'E' THEN 'Evaluación'
    WHEN 'N' THEN 'Tradicional'
    WHEN 'r' THEN 'Renta'
END  USO_CANDADO,
p.ORDEN_COMPRA,
p.FECHA_HORA_CREACION,
p.FECHA_HORA_ULT_MODIF,
p.DESCUENTO_ESPECIAL
FROM USUARIOS U
LEFT JOIN PEDIDOS p ON u.USUARIO_ID = p.USUARIO_ID
LEFT JOIN CANDADOS c ON c.CANDADO_ID = p.CANDADO_ID """

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query(sql)
    db.close()

    df_pedidos = pd.DataFrame(result, columns=column_names)
    return df_pedidos


def extract_pedidos_det() -> pd.DataFrame:
    """Extrae el detalle de transacciones dentro de cada pedido.

    Cada fila representa una línea del pedido con el tipo de transacción
    (agregar, actualizar, incrementar o eliminar sistema) y las versiones/
    licencias de origen y destino.

    Returns:
        pd.DataFrame: DataFrame con las columnas:

        - ``PEDIDO_DET_ID``: Identificador de la línea de detalle.
        - ``PEDIDO_ID``: Pedido al que pertenece.
        - ``TIPO_TRANSACCION``: Agregar sistema | Actualizar sistema (Upgrade) |
          Incrementar licencias | Eliminar sistema del candado.
        - ``VERSION_ACTUAL_ALIAS``: Alias de la versión del sistema resultante.
        - ``VERSION_ORIGEN_ALIAS``: Alias de la versión del sistema de origen.
        - ``TIPO_LICENCIA_ACTUAL``: Nombre del tipo de licencia resultante.
        - ``TIPO_LICIENCIA_ORIGEN``: Nombre del tipo de licencia de origen.
        - ``USUARIOS_ACTUALES``: Número de usuarios de la licencia resultante.
        - ``USUARIOS_ORIGEN``: Número de usuarios de la licencia de origen.
        - ``FECHA_HORA_CREACION``: Fecha y hora de creación del pedido.
        - ``FECHA_HORA_ULT_MODIF``: Fecha y hora de última modificación.
    """
    sql = """ SELECT
    pt.PEDIDO_DET_ID,
    pt.PEDIDO_ID,
    CASE pt.TIPO_TRAN
        WHEN 'A' THEN 'Agregar sistema'
        WHEN 'U' THEN 'Actualizar sistema (Upgrade)'
        WHEN 'I' THEN 'Incrementar licencias'
        WHEN 'D' THEN 'Eliminar sistema del candado'
    END AS TIPO_TRANSACCION,
    vs_actual.VERSION_SIS_ALIAS AS VERSION_ACTUAL_ALIAS,
    vs_origen.VERSION_SIS_ALIAS AS VERSION_ORIGEN_ALIAS,
    tl_actual.NOMBRE AS TIPO_LICENCIA_ACTUAL,
    tl_origen.NOMBRE AS TIPO_LICIENCIA_ORIGEN,
    tl_actual.NUM_USUARIOS AS USUARIOS_ACTUALES,
    tl_origen.NUM_USUARIOS AS USUARIOS_ORIGEN,
    p.FECHA_HORA_CREACION,
    p.FECHA_HORA_ULT_MODIF
FROM PEDIDOS p
LEFT JOIN PEDIDOS_DET pt
    ON p.PEDIDO_ID = pt.PEDIDO_ID
LEFT JOIN VERSIONES_SIS vs_actual
    ON pt.VERSION_SIS_ID = vs_actual.VERSION_SIS_ID
LEFT JOIN VERSIONES_SIS vs_origen
    ON pt.VERSION_SIS_ORIG_ID = vs_origen.VERSION_SIS_ID
LEFT JOIN TIPOS_LICENCIAS tl_actual
    ON pt.TIPO_LICENCIA_ID = tl_actual.TIPO_LICENCIA_ID
LEFT JOIN TIPOS_LICENCIAS tl_origen
    ON pt.TIPO_LICENCIA_ORIG_ID = tl_origen.TIPO_LICENCIA_ID  """

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query(sql)
    db.close()

    df_pedidos_det = pd.DataFrame(result, columns=column_names)
    return df_pedidos_det


def extract_cancelaciones() -> pd.DataFrame:
    """Extrae el historial completo de cancelaciones de suscripciones.

    Usa la vista/procedimiento almacenado ``GET_SUSCRIPCIONES_CANCE`` de
    Firebird y la enriquece con datos del cliente, distribuidor, motivo y
    observaciones de cancelación. Incluye la clasificación de antigüedad
    calculada desde ``DIAS_CANCELADA``.

    Returns:
        pd.DataFrame: DataFrame con las columnas principales:

        - ``MOVTO_RENTA_ID``: Movimiento de renta de la cancelación.
        - ``SUSCRIPCION_ID``: Suscripción cancelada.
        - ``NUM_MESES``: Número de meses de la suscripción.
        - ``MODALIDAD``: Modalidad de la suscripción.
        - ``FECHA_CANCELACION``: Fecha efectiva de cancelación.
        - ``DIAS_CANCELADA``: Días transcurridos desde la cancelación.
        - ``DIAS_VENCIDA``: Días que estuvo vencida antes de cancelarse.
        - ``MOTIVO_CANCELACION_ID``, ``MOTIVO_CANCELACION``: Motivo registrado.
        - ``MOTIVO_RECHAZO_COBRO``: Motivo de rechazo si aplica.
        - ``TIPO_CANCELACION``: Cancelación voluntaria | Declinación | Cancelación interna.
        - ``IMPORTE_ULT_RENOVACION``, ``IMPORTE``: Importes relevantes.
        - ``CANDADO_ID``, ``NOMBRE_USUARIO``, ``NOMBRE_DISTRIBUIDOR``.
        - ``TIPO_SUSCRIPCION``, ``FECHA_ACTIVACION``, ``VENCIMIENTO``.
        - ``COMENTARIOS_CANCELACION``: Comentarios del agente.
        - ``NUM_MESES_MOV``: Meses del movimiento de cancelación.
        - ``USO_SOLO_PRUEBA``, ``USUARIO_ID``, ``DISTRIBUIDOR_ID``.
        - ``OBSERVACIONES``: Observaciones del motivo de cancelación.
        - ``ABANDONO``: ``'Si'`` | ``'No'`` según criterios de días vencidos.
        - ``FORMA_PAGO``: Tarjeta | Spei | OXXO | No registrado.
        - ``REGIONAL``, ``CIUDAD``, ``ESTADO``.
        - ``ANIO_CANCELACION``, ``MES_CANCELACION``, ``DIA_CANCELACION``.
    """
    sql = """ SELECT
    (SELECT FIRST 1 MR.MOVTO_RENTA_ID
         FROM MOVTOS_RENTA MR
         WHERE MR.SUSCRIPCION_ID = A.SUSCRIPCION_ID
           AND MR.TIPO = 'C'
           AND MR.ESTATUS_MOVTO = 'A'
         ORDER BY MR.FECHA DESC, MR.MOVTO_RENTA_ID DESC) AS MOVTO_RENTA_ID,
    A.SUSCRIPCION_ID,
    A.NUM_MESES,
    A.MODALIDAD,
    A.FECHA_CANCELACION,
    A.DIAS_CANCELADA,
    A.DIAS_VENCIDA,
    A.MOTIVO_CANCELACION_ID,
    CASE
        WHEN A.MOTIVO_CANCELACION IS NULL THEN 'Sin motivo registrado'
    ELSE A.MOTIVO_CANCELACION END MOTIVO_CANCELACION,
    A.MOTIVO_RECHAZO_COBRO,
    CASE A.TIPO_CANCELACION
        WHEN 'U' THEN 'Cancelación voluntaria'
        WHEN 'S' THEN 'Declinación por transacción'
        WHEN 'M' THEN 'Cancelación interna'
    ELSE A.TIPO_CANCELACION END TIPO_CANCELACION,
    A.IMPORTE_ULT_RENOVACION,
    (SELECT FIRST 1 MR.IMPORTE
         FROM MOVTOS_RENTA MR
         WHERE MR.SUSCRIPCION_ID = A.SUSCRIPCION_ID
           AND MR.TIPO = 'C'
           AND MR.ESTATUS_MOVTO = 'A'
         ORDER BY MR.FECHA DESC, MR.MOVTO_RENTA_ID DESC) AS IMPORTE,
    B.CANDADO_ID,
    C.NOMBRE AS NOMBRE_USUARIO,
    B.NUM_MESES AS NUM_MESES_SUSC,
    D.NOMBRE AS NOMBRE_DISTRIBUIDOR,
    CASE B.TIPO_SUSCRIPCION
        WHEN 'AS' THEN 'Grupos'
        WHEN 'FL' THEN 'Facturador en Línea'
        WHEN 'SI' THEN 'Módulos'
        WHEN 'SS' THEN 'SICS'
        WHEN 'SY' THEN 'Servicios de integración de movimientos bancarios'
    ELSE B.TIPO_SUSCRIPCION END TIPO_SUSCRIPCION,
    B.FECHA_ACTIVACION,
    (SELECT FIRST 1 CA.COMENTARIOS
    FROM CANCELACIONES CA
    WHERE CA.MOVTO_RENTA_ID =
        (SELECT FIRST 1 MR.MOVTO_RENTA_ID
        FROM MOVTOS_RENTA MR
        WHERE MR.SUSCRIPCION_ID = A.SUSCRIPCION_ID
        AND MR.TIPO = 'C'
        AND MR.ESTATUS_MOVTO = 'A'
        ORDER BY MR.FECHA DESC, MR.MOVTO_RENTA_ID DESC)
    ) AS COMENTARIOS_CANCELACION,
    B.FECHA_FIN AS VENCIMIENTO,
    (SELECT FIRST 1 MR.NUM_MESES
    FROM MOVTOS_RENTA MR
    WHERE MR.SUSCRIPCION_ID = A.SUSCRIPCION_ID
    AND MR.TIPO = 'C'
    AND MR.ESTATUS_MOVTO = 'A'
    ORDER BY MR.FECHA DESC, MR.MOVTO_RENTA_ID DESC
    ) AS NUM_MESES_MOV,
    CASE B.USO_SOLO_PRUEBA
        WHEN TRUE THEN 'Si' WHEN FALSE THEN 'No' END USO_SOLO_PRUEBA,
    C.USUARIO_ID, D.DISTRIBUIDOR_ID,
    (SELECT FIRST 1 MC.OBSERVACIONES
    FROM MOTIVOS_CANCELACION MC
    WHERE A.MOTIVO_CANCELACION_ID = MC.MOTIVO_CANCELACION_ID
    ) AS OBSERVACIONES,
    CASE
    WHEN (SELECT FIRST 1 c2.ABANDONO
            FROM CANCELACIONES c2
            WHERE c2.MOVTO_RENTA_ID = (SELECT FIRST 1 MR.MOVTO_RENTA_ID
                                        FROM MOVTOS_RENTA MR
                                        WHERE MR.SUSCRIPCION_ID = A.SUSCRIPCION_ID
                                        AND MR.TIPO = 'C'
                                        AND MR.ESTATUS_MOVTO = 'A'
                                        ORDER BY MR.FECHA DESC, MR.MOVTO_RENTA_ID DESC)
            ) = TRUE THEN 'Si'
    WHEN (SELECT FIRST 1 c2.ABANDONO
            FROM CANCELACIONES c2
            WHERE c2.MOVTO_RENTA_ID = (SELECT FIRST 1 MR.MOVTO_RENTA_ID
                                        FROM MOVTOS_RENTA MR
                                        WHERE MR.SUSCRIPCION_ID = A.SUSCRIPCION_ID
                                        AND MR.TIPO = 'C'
                                        AND MR.ESTATUS_MOVTO = 'A'
                                        ORDER BY MR.FECHA DESC, MR.MOVTO_RENTA_ID DESC)
            ) = FALSE THEN 'No'
    WHEN A.MOTIVO_CANCELACION IS NULL AND A.DIAS_CANCELADA > 45 THEN 'Si'
    WHEN A.MOTIVO_CANCELACION IS NULL AND A.DIAS_CANCELADA <= 45 THEN 'No'
    END AS ABANDONO,
    CASE B.TIPO_FORMA_PAGO
    WHEN 'T' THEN 'Tarjeta' WHEN 'S' THEN 'Spei' WHEN 'O' THEN 'OXXO' ELSE 'No registrado' END FORMA_PAGO,
    CASE WHEN d.DISTRIBUIDOR_PADRE_ID IS NOT null then
    (SELECT FIRST 1 Nombre
    FROM (
    WITH RECURSIVE Padres AS (
    SELECT 1 AS CONTADOR, Distribuidor_ID, Distribuidor_padre_id, REGIONAL_MATRIZ, Tipo
    FROM Distribuidores
    WHERE DISTRIBUIDOR_ID IN (D.distribuidor_id)
    UNION ALL
    SELECT FIRST 1 Contador + 1, Dr.Distribuidor_id, Dr.Distribuidor_padre_id, Dr.REGIONAL_MATRIZ, Dr.Tipo
    FROM Distribuidores Dr
    JOIN Padres P ON Dr.DISTRIBUIDOR_ID = P.DISTRIBUIDOR_PADRE_ID
    WHERE P.regional_matriz IN ('N')  and P.Tipo NOT IN ('R')
    )
    SELECT P.Contador, Ds.DISTRIBUIDOR_ID, Ds.Nombre, Ds.REGIONAL_MATRIZ, Ds.Tipo
    FROM Distribuidores Ds
    JOIN Padres P ON Ds.DISTRIBUIDOR_ID  = P.DISTRIBUIDOR_ID
    ORDER BY Contador DESC
    ) T ) ELSE '' END REGIONAL,
    ciu.NOMBRE AS CIUDAD,
    e.NOMBRE AS ESTADO,
    EXTRACT(YEAR FROM A.FECHA_CANCELACION) AS ANIO_CANCELACION,
    EXTRACT(MONTH FROM A.FECHA_CANCELACION) AS MES_CANCELACION,
    EXTRACT(DAY FROM A.FECHA_CANCELACION) AS DIA_CANCELACION
FROM
    GET_SUSCRIPCIONES_CANCE A
JOIN
    SUSCRIPCIONES B ON A.SUSCRIPCION_ID = B.SUSCRIPCION_ID
LEFT JOIN
    USUARIOS C ON B.USUARIO_ID = C.USUARIO_ID
LEFT JOIN
    DISTRIBUIDORES D ON C.DISTRIBUIDOR_ID = D.DISTRIBUIDOR_ID
JOIN CIUDADES ciu ON c.CIUDAD_ID = ciu.CIUDAD_ID
JOIN ESTADOS e ON ciu.ESTADO_ID = e.ESTADO_ID  """

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query(sql)
    db.close()

    df_cancelaciones = pd.DataFrame(result, columns=column_names)
    return df_cancelaciones


def extract_modulos_suscripciones() -> pd.DataFrame:
    """Extrae los módulos contratados por movimiento de renta.

    Relaciona ``MOVTOS_RENTA`` con la imagen del movimiento
    (``MOVTOS_RENTA_IMAGEN``) para obtener los sistemas y tipos de licencia
    vigentes en cada cobro.

    Returns:
        pd.DataFrame: DataFrame con las columnas:

        - ``SUSCRIPCION_ID``: Suscripción asociada al movimiento.
        - ``USUARIO_ID``: Usuario de la suscripción.
        - ``SISTEMA_ID``: Identificador del sistema/módulo.
        - ``MODULO``: Nombre del módulo.
        - ``TIPO_LICENCIA_ID``: Identificador del tipo de licencia.
        - ``CAPACIDAD``: Nombre del tipo de licencia (capacidad de usuarios).
        - ``NUM_USUARIOS``: Número de usuarios de esa licencia.
        - ``IMPORTE_UNITARIO``: Importe unitario del módulo en el movimiento.
        - ``MOVTO_RENTA_ID``: Movimiento de renta al que corresponde.
    """
    sql = """  SELECT s.SUSCRIPCION_ID, s.USUARIO_ID,
    sis.SISTEMA_ID, sis.NOMBRE AS MODULO,
    tl.TIPO_LICENCIA_ID, tl.NOMBRE AS "CAPACIDAD", tl.NUM_USUARIOS,
    mri.IMPORTE_UNITARIO,
    mr.MOVTO_RENTA_ID
    FROM MOVTOS_RENTA mr
    LEFT JOIN MOVTOS_RENTA_IMAGEN AS mri ON mr.MOVTO_RENTA_ID = mri.MOVTO_RENTA_ID
    LEFT JOIN SUSCRIPCIONES AS s ON mr.SUSCRIPCION_ID = s.SUSCRIPCION_ID
    JOIN SISTEMAS sis ON mri.SISTEMA_ID = sis.SISTEMA_ID
    JOIN TIPOS_LICENCIAS tl ON mri.TIPO_LICENCIA_ID = tl.TIPO_LICENCIA_ID; """

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query(sql)
    db.close()

    df_modulos_suscripciones = pd.DataFrame(result, columns=column_names)
    return df_modulos_suscripciones


def extract_detalle_clientes_suscripciones() -> pd.DataFrame:
    """Extrae KPIs de actividad por suscripción y clasifica al usuario.

    Agrega los conteos de movimientos (Activaciones, Renovaciones,
    Cancelaciones, Incrementos, Reactivaciones) y clasifica al usuario
    como: Nuevo, Recurrente, Prueba, Irregular, Finiquitado, etc.
    También recupera las fechas de última cancelación y reactivación.

    Returns:
        pd.DataFrame: DataFrame con las columnas:

        - ``USUARIO_ID``: Identificador del usuario.
        - ``NOMBRE``: Nombre del usuario.
        - ``SUSCRIPCION_ID``: Identificador de la suscripción.
        - ``Activaciones``: Conteo de movimientos de tipo ``'A'``.
        - ``Renovaciones``: Conteo de movimientos de tipo ``'R'``.
        - ``Cancelaciones``: Conteo de movimientos de tipo ``'C'``.
        - ``Incrementos``: Conteo de movimientos de tipo ``'I'``.
        - ``Reactivaciones``: Conteo de movimientos de tipo ``'S'``.
        - ``TIPO_USUARIO``: Usuario Nuevo | Prueba | Recurrente | Irregular |
          con suscripción cancelada | finiquitado | pendiente.
        - ``MOVTO_CANC_ID``: ID del último movimiento de cancelación.
        - ``FECHA_CANCELACION``: Fecha de la última cancelación.
        - ``MOVTO_REACT_ID``: ID del último movimiento de reactivación.
        - ``FECHA_REACTIVACION``: Fecha de la última reactivación.
        - ``DIAS_TRANSCURRIDOS``: Días entre la última cancelación y reactivación.
        - ``FECHA_CANCELACION2``: Fecha de la penúltima cancelación.
    """
    sql = """ SELECT
    u.USUARIO_ID,
    u.NOMBRE,
    s.SUSCRIPCION_ID,
    COUNT(CASE WHEN mr.TIPO = 'A' THEN 1 END) AS Activaciones,
    COUNT(CASE WHEN mr.TIPO = 'R' THEN 1 END) AS Renovaciones,
    COUNT(CASE WHEN mr.TIPO = 'C' THEN 1 END) AS Cancelaciones,
    COUNT(CASE WHEN mr.TIPO = 'I' THEN 1 END) AS Incrementos,
    COUNT(CASE WHEN mr.TIPO = 'S' THEN 1 END) AS Reactivaciones,
    CASE
        WHEN s.ESTATUS = 'C' THEN 'Usuario con suscripción cancelada'
        WHEN s.ESTATUS = 'F' THEN 'Usuario finiquitado'
        WHEN s.ESTATUS = 'P' THEN 'Usuario con suscripción pendiente de activar'
        WHEN s.ESTATUS = 'A' AND
            COUNT(CASE WHEN mr.TIPO = 'A' THEN 1 END) = 1 AND
            COUNT(CASE WHEN mr.TIPO = 'R' THEN 1 END) = 0 AND
            COUNT(CASE WHEN mr.TIPO = 'C' THEN 1 END) <= 1 AND
            COUNT(CASE WHEN mr.TIPO = 'S' THEN 1 END) = 0
        THEN 'Usuario Prueba'
        WHEN s.ESTATUS = 'A' AND COUNT(CASE WHEN mr.TIPO = 'R' THEN 1 END) > 1 AND
            COUNT(CASE WHEN mr.TIPO = 'R' THEN 1 END) > COUNT(CASE WHEN mr.TIPO = 'C' THEN 1 END)
        THEN 'Usuario Recurrente'
        WHEN s.ESTATUS = 'A' AND
            COUNT(CASE WHEN mr.TIPO = 'A' THEN 1 END) = 1 AND
            COUNT(CASE WHEN mr.TIPO = 'R' THEN 1 END) <= 1 AND
            COUNT(CASE WHEN mr.TIPO = 'C' THEN 1 END) <= 1 AND
            COUNT(CASE WHEN mr.TIPO = 'S' THEN 1 END) <= 1
        THEN 'Usuario Nuevo'
        WHEN s.ESTATUS = 'A' AND
            COUNT(CASE WHEN mr.TIPO = 'A' THEN 1 END) > 0 AND
            COUNT(CASE WHEN mr.TIPO = 'S' THEN 1 END) > 0 AND
            COUNT(CASE WHEN mr.TIPO = 'C' THEN 1 END) >= COUNT(CASE WHEN mr.TIPO = 'R' THEN 1 END)
        THEN 'Usuario Irregular'
        ELSE 'Usuario Nuevo'
    END AS TIPO_USUARIO,
    (SELECT FIRST 1 MR.MOVTO_RENTA_ID
         FROM MOVTOS_RENTA MR
         WHERE MR.SUSCRIPCION_ID = s.SUSCRIPCION_ID
           AND MR.TIPO = 'C'
           AND MR.ESTATUS_MOVTO = 'A'
         ORDER BY MR.FECHA DESC, MR.MOVTO_RENTA_ID DESC) AS MOVTO_CANC_ID,
    (SELECT FIRST 1 MR."FECHA"
          FROM MOVTOS_RENTA MR
          WHERE MR.SUSCRIPCION_ID = s.SUSCRIPCION_ID
          AND MR.TIPO = 'C'
          AND MR.ESTATUS_MOVTO = 'A'
          ORDER BY MR."FECHA" DESC, MR.MOVTO_RENTA_ID DESC) AS FECHA_CANCELACION,
    (SELECT FIRST 1 MR.MOVTO_RENTA_ID
         FROM MOVTOS_RENTA MR
         WHERE MR.SUSCRIPCION_ID = s.SUSCRIPCION_ID
           AND MR.TIPO = 'S'
           AND MR.ESTATUS_MOVTO = 'A'
         ORDER BY MR.FECHA DESC, MR.MOVTO_RENTA_ID DESC) AS MOVTO_REACT_ID,
    (SELECT FIRST 1 MR."FECHA"
          FROM MOVTOS_RENTA MR
          WHERE MR.SUSCRIPCION_ID = s.SUSCRIPCION_ID
          AND MR.TIPO = 'S'
          AND MR.ESTATUS_MOVTO = 'A'
          ORDER BY MR."FECHA" DESC, MR.MOVTO_RENTA_ID DESC) AS FECHA_REACTIVACION,
    DATEDIFF(DAY,
        (SELECT FIRST 1 MR."FECHA"
                  FROM MOVTOS_RENTA MR
                  WHERE MR.SUSCRIPCION_ID = s.SUSCRIPCION_ID
                  AND MR.TIPO = 'C'
                  AND MR.ESTATUS_MOVTO = 'A'
                  ORDER BY MR."FECHA" DESC, MR.MOVTO_RENTA_ID DESC),
        (SELECT FIRST 1 MR."FECHA"
              FROM MOVTOS_RENTA MR
              WHERE MR.SUSCRIPCION_ID = s.SUSCRIPCION_ID
              AND MR.TIPO = 'S'
              AND MR.ESTATUS_MOVTO = 'A'
              ORDER BY MR."FECHA" DESC, MR.MOVTO_RENTA_ID DESC)
        ) AS DIAS_TRANSCURRIDOS,
        (SELECT MR."FECHA"
            FROM MOVTOS_RENTA mr
            WHERE MR.SUSCRIPCION_ID = s.SUSCRIPCION_ID
              AND MR.TIPO = 'C'
              AND MR.ESTATUS_MOVTO = 'A'
            ORDER BY "FECHA" DESC, MR.MOVTO_RENTA_ID DESC
            ROWS 2 TO 2) AS FECHA_CANCELACION2
FROM
    USUARIOS u
JOIN
    SUSCRIPCIONES s ON u.USUARIO_ID = s.USUARIO_ID
JOIN
    MOVTOS_RENTA mr ON s.SUSCRIPCION_ID = mr.SUSCRIPCION_ID
GROUP BY
    u.USUARIO_ID, s.SUSCRIPCION_ID, u.NOMBRE, s.ESTATUS; """

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query(sql)
    db.close()

    df_clientes_suscripciones = pd.DataFrame(result, columns=column_names)
    return df_clientes_suscripciones


def extract_mov_candados() -> pd.DataFrame:
    """Extrae los movimientos físicos y remotos de candados (licencias).

    Incluye programaciones locales y remotas, cambios de estatus, cambios
    de distribuidor y conversiones de candado virtual, para candados de
    renta (``USO = 'r'``) y propiedad (``USO = 'N'``).

    Returns:
        pd.DataFrame: DataFrame con las columnas:

        - ``MOVTO_ID``: Identificador del movimiento.
        - ``FECHA``: Fecha del movimiento.
        - ``TIPO_MOV``: Descripción del tipo de movimiento (17 tipos posibles).
        - ``TIPO``: Código numérico del tipo (1–17).
        - ``TIPO_TRANSACCION``: Agrega sistema | Actualiza sistema | Incremento.
        - ``CANDADO_ID``: Candado involucrado en el movimiento.
        - ``DISTRIBUIDOR_ID``: Distribuidor que realizó el movimiento.
        - ``USUARIO_ID``: Usuario propietario del candado.
        - ``NOTAS``: Notas libres del movimiento.
        - ``FECHA_HORA_CREACION``: Fecha y hora de creación del registro.
        - ``FECHA_HORA_ULT_MODIF``: Fecha y hora de última modificación.
        - ``CANCELADO``: ``'No'`` | ``'Si'``.
    """
    sql = """  SELECT
m.MOVTO_ID,
m."FECHA",
CASE m.TIPO
    WHEN 1 THEN 'Programación local'
    WHEN 2 THEN 'Programación remota'
    WHEN 3 THEN 'Programación local con intercambio'
    WHEN 4 THEN 'Recepción de candado pendiente reutilizable'
    WHEN 5 THEN 'Recepción de candado pendiente desechado'
    WHEN 6 THEN 'Reporte de candado Robado'
    WHEN 7 THEN 'Cambio a estatus Reutilizable'
    WHEN 8 THEN 'Cambio a estatus Desechado'
    WHEN 9 THEN 'Cambio a estatus Pendiente de recibir'
    WHEN 10 THEN 'Eliminar sistemas del candado'
    WHEN 11 THEN 'Programación local stock'
    WHEN 12 THEN 'Programación remota stock'
    WHEN 13 THEN 'Programación remota stock con intercambio'
    WHEN 14 THEN 'Programación local por reposición de candado robado'
    WHEN 15 THEN 'Cambio de Distribuidor del usuario'
    WHEN 16 THEN 'Cambio de usuario del candado'
    WHEN 17 THEN 'Conversión de candado virtual'
END TIPO_MOV,
m.TIPO,
CASE (SELECT FIRST 1 md.TIPO_TRAN
         FROM MOVTOS_DET md
         WHERE md.MOVTO_ID = m.MOVTO_ID
         ORDER BY md.MOVTO_ID DESC, md.MOVTO_DET_ID DESC)
      WHEN 'A' THEN 'Agrega sistema'
      WHEN 'U' THEN 'Actualiza sistema'
      WHEN 'I' THEN 'Incremento'
END TIPO_TRANSACCION,
m.CANDADO_ID,
m.DISTRIBUIDOR_ID,
m.USUARIO_ID, NOTAS,
m.FECHA_HORA_CREACION,
m.FECHA_HORA_ULT_MODIF,
CASE m.CANCELADO
    WHEN 'N' THEN 'No'
    WHEN 'S' THEN 'Si'
END CANCELADO
FROM MOVTOS m
JOIN CANDADOS c ON c.CANDADO_ID = m.CANDADO_ID
JOIN USUARIOS u ON (U.USUARIO_ID = C.USUARIO_ID AND C.USO IN ('N','r')) """

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query(sql)
    db.close()

    df_mov_candados = pd.DataFrame(result, columns=column_names)
    return df_mov_candados


def extract_clientes_nuevos_venta(
    fecha_ini,
    fecha_fin,
    id_distribuidor: int,
    obtener_arbol_completo: bool,
    excluir_distribuidor_id: int = 7476,
) -> pd.DataFrame:
    """Extrae clientes nuevos en modalidad Tradicional para el periodo indicado.

    Usa el procedimiento almacenado ``USUARIOS_NUEVOS_PER`` de Firebird y filtra
    únicamente candados de propiedad (``USO = 'N'``). Excluye el distribuidor
    raíz configurado para evitar contaminar el reporte con movimientos internos.

    Sin cambios de fondo respecto a la versión original: el SP ya ancla contra el
    historial absoluto del usuario mediante
    ``NOT EXISTS (MOVTOS del usuario con FECHA < fecha_ini AND CANCELADO='N')``,
    así que un segundo candado nunca vuelve a marcarlo como nuevo.

    Args:
        fecha_ini (date): Fecha de inicio del periodo (inclusive).
        fecha_fin (date): Fecha de fin del periodo (inclusive).
        id_distribuidor (int): Distribuidor a consultar. ``0`` = global (sin filtro).
        obtener_arbol_completo (bool): Si ``True`` incluye toda la jerarquía del
            distribuidor (flag ``'S'``), si ``False`` solo el nivel indicado (``'N'``).
        excluir_distribuidor_id (int): ID del distribuidor a excluir (p. ej. casa
            matriz). Por defecto ``7476``.

    Returns:
        pd.DataFrame: DataFrame con las columnas:

        - ``USUARIO_ID``: Identificador del cliente nuevo.
        - ``DISTRIBUIDOR_ID``: Distribuidor que registró la venta.
        - ``CANDADO_ID``: Candado de propiedad asignado.
        - ``FECHA_PROG``: Fecha de la programación del candado.
    """
    arbol_flag = "S" if obtener_arbol_completo else "N"
    sql = """
        SELECT P.USUARIO_ID, P.DISTRIBUIDOR_ID, P.CANDADO_ID, P.FECHA_PROG
        FROM USUARIOS_NUEVOS_PER(?, ?, ?, ?) P
        JOIN CANDADOS C ON C.CANDADO_ID = P.CANDADO_ID AND C.USO = 'N'
        WHERE P.DISTRIBUIDOR_ID <> ?
        ORDER BY P.USUARIO_ID, P.FECHA_PROG
    """
    params = (fecha_ini, fecha_fin, id_distribuidor, arbol_flag, excluir_distribuidor_id)

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query_ntb_params(sql, params)
    db.close()

    if result is None:
        return pd.DataFrame(columns=["USUARIO_ID", "DISTRIBUIDOR_ID", "CANDADO_ID", "FECHA_PROG"])
    return pd.DataFrame(result, columns=column_names)


def extract_clientes_nuevos_renta(
    fecha_ini,
    fecha_fin,
    id_distribuidor: int,
    obtener_arbol_completo: bool,
    excluir_distribuidor_id: int = 7476,
    exigir_folio_directo: bool = False,
) -> pd.DataFrame:
    """Extrae clientes nuevos en modalidad Suscripción para el periodo indicado.

    Identifica el **primer cobro pagado del usuario** y devuelve una sola fila
    por cliente.

    El ancla se calcula con ``ROW_NUMBER()`` particionado por ``USUARIO_ID``
    sobre **todo el historial**, y el periodo se aplica *después*. Eso hace que
    la fecha de cliente nuevo sea una propiedad absoluta del usuario: correr el
    rango completo de una vez da lo mismo que correr los cortes mensuales.

    La versión anterior correlacionaba el ``NOT EXISTS`` por ``SUSCRIPCION_ID``,
    así que cada suscripción adicional del mismo cliente volvía a calificar como
    "primer cobro" y el cliente reaparecía en meses posteriores.

    **Fecha de cobro efectiva.** Cuando el cobro se factura de forma agrupada, la
    fila del cliente trae ``FECHA_COBRO`` en ``NULL`` y tanto el folio como la
    fecha viven en el movimiento agrupador (una suscripción tipo ``AG``). Por eso
    se resuelve con ``COALESCE(MR.FECHA_COBRO, AGR.FECHA_COBRO)`` siguiendo
    ``MOVTO_RENTA_AGRUPADOR_ID``, y el orden del ancla usa esa fecha en lugar de
    ``MOVTOS_RENTA."FECHA"``, que tiene 144 filas con año ``0001`` o ``9999``.

    Solo incluye candados de renta (``USO='r'``), que es el universo de Módulos:
    los demás tipos de suscripción no tienen candado.

    Args:
        fecha_ini (date): Fecha de inicio del rango (``FECHA_COBRO BETWEEN``).
        fecha_fin (date): Fecha de fin del rango (``FECHA_COBRO BETWEEN``).
        id_distribuidor (int): Distribuidor a consultar. ``0`` = global (sin filtro).
        obtener_arbol_completo (bool): Si ``True`` usa ``GET_ARBOL_DISTRIB`` para
            incluir la jerarquía completa del distribuidor.
        excluir_distribuidor_id (int): ID del distribuidor a excluir. Por defecto ``7476``.
            Su historial sí cuenta como antigüedad; solo se omite del reporte.
        exigir_folio_directo (bool): Si ``True`` conserva las condiciones de
            candidatura del proceso anterior (``FACTURA_MSP_FOLIO`` y ``MOVTO_ID``
            obligatorios en la fila reportable). En ``False``, el default, el ancla
            y la fila reportable comparten definición y se recuperan los clientes
            cuyo primer cobro se facturó por agrupador.

    Returns:
        pd.DataFrame: Una fila por usuario, con las columnas:

        - ``MOVTO_RENTA_ID``: ID del movimiento del primer cobro pagado.
        - ``SUSCRIPCION_ID``: ID de la suscripción.
        - ``FECHA_COBRO``: Fecha efectiva del primer cobro.
        - ``USUARIO_ID``: Identificador del cliente.
        - ``CANDADO_ID``: Candado de renta asociado.
        - ``MOVTO_ID``: ID del movimiento de candado relacionado.
        - ``DISTRIBUIDOR_ID``: Distribuidor que registró la activación.
        - ``FECHA_HORA_CREACION``: Timestamp de creación del movimiento de candado.
    """
    folio_filter = (
        "AND T.FACTURA_MSP_FOLIO IS NOT NULL AND T.MOVTO_ID IS NOT NULL"
        if exigir_folio_directo else ""
    )

    if not id_distribuidor:
        distrib_filter = ""
        extra_params: tuple = ()
    elif obtener_arbol_completo:
        distrib_filter = "AND T.DISTRIBUIDOR_ID IN (SELECT DISTRIBUIDOR_ID FROM GET_ARBOL_DISTRIB(?, 'R', 'S'))"
        extra_params = (id_distribuidor,)
    else:
        distrib_filter = "AND T.DISTRIBUIDOR_ID = ?"
        extra_params = (id_distribuidor,)

    sql = f"""
        SELECT
            T.MOVTO_RENTA_ID,
            T.SUSCRIPCION_ID,
            T.FECHA_COBRO,
            T.USUARIO_ID,
            T.CANDADO_ID,
            T.MOVTO_ID,
            T.DISTRIBUIDOR_ID,
            T.FECHA_HORA_CREACION
        FROM (
            SELECT
                MR.MOVTO_RENTA_ID,
                MR.SUSCRIPCION_ID,
                COALESCE(MR.FECHA_COBRO, AGR.FECHA_COBRO) AS FECHA_COBRO,
                S.USUARIO_ID,
                S.CANDADO_ID,
                MR.MOVTO_ID,
                MR.FACTURA_MSP_FOLIO,
                COALESCE(M.DISTRIBUIDOR_ID, U.DISTRIBUIDOR_ID) AS DISTRIBUIDOR_ID,
                M.FECHA_HORA_CREACION,
                ROW_NUMBER() OVER (
                    PARTITION BY S.USUARIO_ID
                    ORDER BY COALESCE(MR.FECHA_COBRO, AGR.FECHA_COBRO), MR.MOVTO_RENTA_ID
                ) AS RN
            FROM MOVTOS_RENTA MR
            JOIN SUSCRIPCIONES S ON S.SUSCRIPCION_ID = MR.SUSCRIPCION_ID
            JOIN USUARIOS      U ON U.USUARIO_ID     = S.USUARIO_ID
            JOIN CANDADOS      C ON C.CANDADO_ID     = S.CANDADO_ID AND C.USO = 'r'
            LEFT JOIN MOVTOS   M ON M.MOVTO_ID       = MR.MOVTO_ID
            LEFT JOIN MOVTOS_RENTA AGR ON AGR.MOVTO_RENTA_ID = MR.MOVTO_RENTA_AGRUPADOR_ID
            WHERE MR.ESTATUS_MOVTO   = 'A'
              AND MR.ESTATUS_PROCESO = 'A'
              AND MR.IMPORTE > 0
              AND COALESCE(MR.FECHA_COBRO, AGR.FECHA_COBRO) IS NOT NULL
              AND (MR.FACTURA_MSP_FOLIO IS NOT NULL OR MR.MOVTO_RENTA_AGRUPADOR_ID IS NOT NULL)
        ) T
        WHERE T.RN = 1
          AND T.FECHA_COBRO BETWEEN ? AND ?
          AND T.DISTRIBUIDOR_ID <> ?
          {folio_filter}
          {distrib_filter}
        ORDER BY T.USUARIO_ID, T.FECHA_COBRO
    """
    params = (fecha_ini, fecha_fin, excluir_distribuidor_id) + extra_params

    db = FirebirdDB()
    db.connect()
    result, column_names = db.execute_query_ntb_params(sql, params)
    db.close()

    if result is None:
        return pd.DataFrame(columns=[
            "MOVTO_RENTA_ID", "SUSCRIPCION_ID", "FECHA_COBRO", "USUARIO_ID",
            "CANDADO_ID", "MOVTO_ID", "DISTRIBUIDOR_ID", "FECHA_HORA_CREACION",
        ])

    df = pd.DataFrame(result, columns=column_names)

    # El ancla ya garantiza unicidad por usuario; se deja explícito como control.
    if not df.empty and df["USUARIO_ID"].duplicated().any():
        raise AssertionError(
            "El ancla por USUARIO_ID no está siendo único: "
            f"{df['USUARIO_ID'].duplicated().sum()} filas repetidas."
        )
    return df