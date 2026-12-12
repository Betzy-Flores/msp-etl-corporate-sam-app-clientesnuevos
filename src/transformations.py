"""
Módulo de transformación de datos del pipeline ETL MicroSIP.

Contiene las 14 funciones de transformación (una por dataset) que reciben
DataFrames crudos de la etapa de extracción, aplican limpieza, normalización
y enriquecimiento, y devuelven DataFrames listos para la carga en S3.

Además incluye dos clases de análisis avanzado:

- :class:`PersMovtoRenta`: Recupera movimientos de renta pagados con el
  indicador ``ES_PRIMER_PAGO`` para un periodo dado.
- :class:`PersDesempenoDistribuidores`: Genera el dataset mensual de
  **desempeño de mercado nuevo** con indicadores de clientes, candados y
  módulos nuevos por distribuidor (renta y propiedad).

Convenciones de limpieza aplicadas en todo el módulo:

* Los campos de texto se normalizan con :func:`_limpiar_espacios` (NBSP,
  tabs, espacios múltiples, vacíos → ``NaN``).
* Las fechas de tipo *timestamp* se truncan al segundo con
  :func:`_to_timestamp_s`; las de tipo *date* se convierten con
  :func:`_to_date`.
* Las comas y comillas en campos que se exportan a CSV se eliminan con
  :func:`limpiar_campo` para evitar problemas de parseo.

Autor: Josué Alejandro Ruiz Chimal
Fecha de creación: 2024-09-03
Versión: 1.0.0
"""

import pandas as pd
import numpy as np
from datetime import datetime
from pandas.tseries.offsets import MonthEnd
import os
import re
import unicodedata
from difflib import SequenceMatcher


# ------------------------------
# Helpers para normalizar fechas
# ------------------------------
def _to_timestamp_s(df: pd.DataFrame, cols) -> None:
    """Convierte columnas de fecha-hora a ``datetime64[ns]`` truncado al segundo.

    Modifica el DataFrame **en sitio** sin devolver copia. Las columnas que no
    existen en el DataFrame se ignoran silenciosamente.

    Args:
        df (pd.DataFrame): DataFrame a modificar.
        cols (str | list[str]): Nombre o lista de nombres de columnas a convertir.
    """
    if isinstance(cols, str):
        cols = [cols]
    for c in cols:
        if c in df.columns:
            df[c] = pd.to_datetime(df[c], errors='coerce').dt.floor('s')

def _to_date(df: pd.DataFrame, cols) -> None:
    """Convierte columnas de fecha-hora a ``date`` (sin componente de hora).

    Modifica el DataFrame **en sitio**. Los valores que no pueden convertirse
    se reemplazan con ``NaT``.

    Args:
        df (pd.DataFrame): DataFrame a modificar.
        cols (str | list[str]): Nombre o lista de nombres de columnas a convertir.
    """
    if isinstance(cols, str):
        cols = [cols]
    for c in cols:
        if c in df.columns:
            df[c] = pd.to_datetime(df[c], errors='coerce').dt.date

def _limpiar_espacios(df: pd.DataFrame, upper_cols=None) -> pd.DataFrame:
    """Normaliza los espacios y vacíos en todas las columnas de texto del DataFrame.

    Aplica las siguientes transformaciones a las columnas de tipo ``object`` o
    ``string``:

    * Reemplaza el carácter NBSP (``\\u00A0``) y tabuladores por espacio normal.
    * Colapsa múltiples espacios consecutivos en un único espacio.
    * Elimina espacios al inicio y al final (strip).
    * Convierte cadenas vacías en ``pd.NA``.

    Args:
        df (pd.DataFrame): DataFrame a normalizar.
        upper_cols: Parámetro reservado para uso futuro (no implementado).

    Returns:
        pd.DataFrame: El mismo DataFrame con las columnas de texto normalizadas.
    """
    str_cols = df.select_dtypes(include=['object', 'string']).columns

    if len(str_cols) == 0:
        return df

    # Asegurar dtype string para operaciones .str robustas
    df[str_cols] = df[str_cols].apply(lambda s: s.astype('string'))

    # Normalización de espacios y limpieza
    df[str_cols] = (
        df[str_cols]
        .apply(lambda s: s.str.replace('\u00A0', ' ', regex=False))  # NBSP -> espacio
        .apply(lambda s: s.str.replace('\t', ' ', regex=False))      # tab -> espacio
        .apply(lambda s: s.str.replace(r'\s+', ' ', regex=True))     # colapsar espacios
        .apply(lambda s: s.str.strip())                              # trim
    )

    # Vacíos -> NaN
    df[str_cols] = df[str_cols].where(df[str_cols].ne(''), pd.NA)

    return df
            
# FUNCIÓN DE TRANSFORMACIÓN DE DATOS DE CLIENTES MICROSIP
def transform_clientes_msp(clientes_raw):
    """
    Esta función realiza la transformación de los datos de usuarios.

    Parámetros:
    - clientes_raw: DataFrame que contiene los datos de usuarios sin procesar.

    Retorna:
    - clientes_stage: DataFrame con los datos de usuarios transformados.
    """
    print("Transformando datos de usuarios...")

    # Copia el DataFrame original para evitar modificar los datos originales
    clientes_stage = clientes_raw.copy()
    
    # --- LIMPIEZA DE COMAS EN CAMPOS CLAVE ---
    clientes_stage['CLIENTE'] = clientes_stage['CLIENTE'].astype(str).str.replace(',', '', regex=False)
    clientes_stage['NOMBRE_COMERCIAL'] = clientes_stage['NOMBRE_COMERCIAL'].astype(str).str.replace(',', '', regex=False)
    clientes_stage['CLIENTE'] = clientes_stage['CLIENTE'].astype(str).str.replace('"', '', regex=False)
    clientes_stage['NOMBRE_COMERCIAL'] = clientes_stage['NOMBRE_COMERCIAL'].astype(str).str.replace('"', '', regex=False)
    clientes_stage['REGIONAL'] = clientes_stage['REGIONAL'].astype(str).str.replace(',', '', regex=False)
    clientes_stage['CONTACTO'] = clientes_stage['CONTACTO'].astype(str).str.replace(',', '', regex=False)
    clientes_stage['CIUDAD'] = clientes_stage['CIUDAD'].astype(str).str.replace(',', '', regex=False)
    clientes_stage['EMAIL'] = clientes_stage['EMAIL'].astype(str).str.replace(',', '.', regex=False)
    clientes_stage.loc[clientes_stage['GIRO'] == 'Cines, Teatros, étc.', 'GIRO'] = 'Cines y Teatros'
    clientes_stage.loc[clientes_stage['CLIENTE'] == 'A&Q ALFA LLANTAS', 'CLIENTE'] = 'A y Q ALFA LLANTAS'
    
    # Rellena los valores nulos en la columna 'NOMBRE_COMERCIAL' con 'Sin nombre comercial'
    clientes_stage['NOMBRE_COMERCIAL'] = clientes_stage['NOMBRE_COMERCIAL'].fillna('SIN NOMBRE COMERCIAL')

    # Rellena los valores nulos en la columna 'EMAIL' con 'Sin email'
    clientes_stage['EMAIL'] = clientes_stage['EMAIL'].fillna('Sin email')

    # Rellena los valores nulos en la columna 'TELEFONO' con 'Sin teléfono de contacto'
    clientes_stage['TELEFONO'] = clientes_stage['TELEFONO'].fillna('Sin teléfono de contacto')

    # Rellena los valores nulos en la columna 'RFC' con 'Sin RFC registrado'
    clientes_stage['RFC'] = clientes_stage['RFC'].fillna('Sin RFC registrado')

    # Rellena los valores nulos en la columna 'CODIGO_POSTAL' con 'Sin C.P registrado'
    clientes_stage['CODIGO_POSTAL'] = clientes_stage['CODIGO_POSTAL'].fillna('Sin C.P registrado')

    # Rellena los valores nulos en la columna 'CONTACTO' con 'Sin dato de contacto registrado'
    clientes_stage['CONTACTO'] = clientes_stage['CONTACTO'].fillna('Sin dato de contacto registrado')

    # Verifica si la columna 'REGIONAL' está vacía o contiene un valor vacío y asigna 'Sin regional asignada' en esos casos
    vacios = clientes_stage['REGIONAL'].isnull() | (clientes_stage['REGIONAL'] == '')
    clientes_stage.loc[vacios, 'REGIONAL'] = 'Sin regional asignada'
    
    # Verifica si la columna 'RAMO' está vacía o contiene un valor vacío y asigna 'Sin ramo definido' en esos casos
    vacios = clientes_stage['RAMO'].isnull() | (clientes_stage['RAMO'] == '')
    clientes_stage.loc[vacios, 'RAMO'] = 'Sin ramo definido'
    
    # Verifica si la columna 'GIRO' está vacía o contiene un valor vacío y asigna 'Sin giro definido' en esos casos
    vacios = clientes_stage['GIRO'].isnull() | (clientes_stage['GIRO'] == '')
    clientes_stage.loc[vacios, 'GIRO'] = 'Sin giro definido'

    # Verifica si la columna 'NOMBRE_COMERCIAL' contiene los valores 'Mismo', 'El Mismo' o vacío y los reemplaza con el valor de la columna 'CLIENTE'
    clientes_stage.loc[clientes_stage['NOMBRE_COMERCIAL'].isin(['MISMO', 'EL MISMO', '']), 'NOMBRE_COMERCIAL'] = clientes_stage['CLIENTE']
    
    # Normaliza el valor de ESTADO si es 'Distrito Federal' o 'CDMX'
    clientes_stage.loc[clientes_stage['ESTADO'].isin(['Distrito Federal', 'CDMX']), 'ESTADO'] = 'Ciudad de México'

    # Agrega la columna PAIS con valor 'MX'
    clientes_stage['PAIS'] = 'MX'
    
    # --- Ajuste de FECHA_HORA_CREACION (solo timestamp) ---
    _to_timestamp_s(clientes_stage, 'FECHA_HORA_CREACION')
    #for col in ["FECHA_HORA_CREACION"]:
    #    if col in clientes_stage.columns:
    #        clientes_stage[col] = pd.to_datetime(clientes_stage[col], errors="coerce")
            
    # Retorna el DataFrame con los datos de usuarios transformados
    return clientes_stage

# FUNCIÓN DE TRANSFORMACIÓN DE DATOS DE MODULOS MICROSIP
def transform_modulos_msp(modulos_raw):
    """
    Transforma los datos de módulos de Microsip.

    Parameters:
    modulos_raw (DataFrame): Los datos brutos de los módulos de Microsip.

    Returns:
    DataFrame: Los datos transformados de los módulos de Microsip.
    """
    print("Transformando datos de módulos Microsip ...")
    modulos_stage = modulos_raw
    return modulos_stage

# FUNCIÓN DE TRANSFORMACIÓN DE DATOS DE MODULOS MICROSIP
def transform_candados_msp(candados_raw):
    """
    Transforma los datos de candados de Microsip.

    Esta función realiza las siguientes transformaciones en los datos de candados:
    1. Copia el DataFrame original para evitar modificar los datos originales.
    2. Agrupa los datos por 'USUARIO_ID', 'VERSIONSYSMSP' y 'USO_CANDADO' y calcula el tamaño de cada grupo.
    3. Crea un DataFrame con el conteo de cada combinación de 'USUARIO_ID' y 'VERSIONSYSMSP'.
    4. Crea un DataFrame con el valor máximo de 'USO_CANDADO' para cada combinación de 'USUARIO_ID' y 'VERSIONSYSMSP'.
    5. Fusiona los DataFrames anteriores y asigna el valor 'Mixto' a 'USO_CANDADO' cuando el conteo sea igual a 1.
    6. Elimina las columnas innecesarias.
    7. Fusiona el DataFrame original con el DataFrame de tipos de candado.
    8. Reemplaza el valor de 'USO_CANDADO' original con el valor calculado.
    9. Reordena las columnas para colocar 'USO_CANDADO' en su posición original.
    10. Elimina la columna 'USO_CANDADO_x'.

    Parámetros:
    - candados_raw (pandas.DataFrame): El DataFrame con los datos de candados sin transformar.

    Retorna:
    - candados_stage (pandas.DataFrame): El DataFrame con los datos de candados transformados.
    """
    print("Transformando datos de candados Microsip ...")
    # Copia el DataFrame original para evitar modificar los datos originales
    candados_stage = candados_raw.copy()
    candados_stage['CANDADO_ID'].astype(str)

    # Agrega el código para obtener el tipo de candado
    users_use_type = candados_stage.groupby(['USUARIO_ID', 'VERSIONSYSMSP', 'USO_CANDADO']).size().reset_index(drop=False)

    users_use_type_count = pd.DataFrame(users_use_type.groupby(['USUARIO_ID', 'VERSIONSYSMSP']).count())
    users_use_type_max = pd.DataFrame(users_use_type.groupby(['USUARIO_ID', 'VERSIONSYSMSP']).max())
    users_use_type_merge = pd.merge(users_use_type_max, users_use_type_count, on=['USUARIO_ID', 'VERSIONSYSMSP']).reset_index(drop=False)

    users_use_type_merge['USO_CANDADO'] = np.where(users_use_type_merge['USO_CANDADO_y'] == 1, users_use_type_merge['USO_CANDADO_x'], 'Mixto')
    users_use_type_merge.drop(['USO_CANDADO_x', 'USO_CANDADO_y', '0_x','0_y'], axis = 1, inplace=True)

    # Fusiona el DataFrame original con el DataFrame de tipos de candado
    candados_stage = pd.merge(candados_stage, users_use_type_merge, on=['USUARIO_ID', 'VERSIONSYSMSP'], how='left')

    # Reemplaza el 'USO_CANDADO' original con el nuevo 'USO_CANDADO' calculado
    candados_stage['USO_CANDADO'] = candados_stage['USO_CANDADO_y']
    candados_stage.drop('USO_CANDADO_y', axis=1, inplace=True)

    # Reordena las columnas para colocar 'USO_CANDADO' en el lugar donde estaba 'USO_CANDADO_x'
    cols = candados_stage.columns.tolist()
    cols.insert(cols.index('USO_CANDADO_x'), cols.pop(cols.index('USO_CANDADO')))
    candados_stage = candados_stage[cols]
    candados_stage.drop('USO_CANDADO_x', axis=1, inplace=True)
    # --- Ajuste de fechas ---
    _to_timestamp_s(candados_stage, 'FECHA_HORA_CREACION')
    _to_date(candados_stage, 'FECHA_EXPIRACION')
    #for col in ["FECHA_HORA_CREACION","FECHA_EXPIRACION"]:
    #    if col in candados_stage.columns:
    #        candados_stage[col] = pd.to_datetime(candados_stage[col], errors="coerce")
    return candados_stage

# FUNCIÓN DE TRANSFORMACIÓN DE VALOR DE MÓDULO DE LOS SISTEMAS MICROSIP
def transform_valor_mod_msp(valor_mod_raw):
    """
    Transforma los datos del valor del módulo de los sistemas Microsip.

    Parámetros:
    valor_mod_raw (DataFrame): El DataFrame con los datos originales del valor del módulo.

    Retorna:
    DataFrame: El DataFrame transformado con los datos del valor del módulo.

    """
    print("Transformando datos de valor de módulo de los sistemas Microsip ...")
    # Copia el DataFrame original para evitar modificar los datos originales
    valor_mod_stage = valor_mod_raw.copy()
    return valor_mod_stage

# FUNCIÓN DE TRANSFORMACIÓN DE SUSCRIPCIONES
def transform_suscripciones_msp(suscripciones_raw):
    print("Transformando datos de Suscripciones Microsip ...")
    # Copia el DataFrame original para evitar modificar los datos originales
    suscripciones_stage = suscripciones_raw.copy()
    # Rellena los valores nulos en la columna 'POLITICA_APLICADA' con 'Sin política aplicada'
    suscripciones_stage['POLITICA_APLICADA'] = suscripciones_stage['POLITICA_APLICADA'].fillna('Sin política aplicada')
    _to_date(suscripciones_stage, 'FECHA_ACTIVACION')
    
    # Limpieza de texto en todas las columnas string
    suscripciones_stage = _limpiar_espacios(
        suscripciones_stage
    )
    #for col in ["FECHA_ACTIVACION"]:
    #    if col in suscripciones_stage.columns:
    #        suscripciones_stage[col] = pd.to_datetime(suscripciones_stage[col], errors="coerce")
    return suscripciones_stage

def limpiar_campo(texto, default: str = "") -> str:
    """Limpia en profundidad un campo de texto para exportación segura a CSV.

    Aplica las siguientes transformaciones en orden:

    1. Convierte a ``str`` y normaliza Unicode (NFKD) para quitar acentos
       e invisibles.
    2. Elimina comas, comillas rectas y tipográficas, puntos y guiones.
    3. Reemplaza saltos de línea y tabuladores por espacios.
    4. Elimina cualquier carácter que no sea letra, número o espacio
       (incluye letras acentuadas y ñ).
    5. Colapsa espacios múltiples y aplica strip.
    6. Si el resultado queda vacío, devuelve ``default``.

    Args:
        texto: Valor de entrada. Si es ``NaN`` o ``None`` devuelve ``default``.
        default (str): Valor a devolver cuando el texto queda vacío tras la
            limpieza. Por defecto cadena vacía ``""``.

    Returns:
        str: Texto limpio listo para escribir en CSV.
    """
    if pd.isnull(texto):
        return default

    # Convertir a string
    texto = str(texto)

    # Normalizar (quita acentos y caracteres invisibles)
    texto = unicodedata.normalize("NFKD", texto)

    # Eliminar comillas rectas y curvas, comas, saltos de línea, tabs y puntos/guiones
    texto = texto.replace(',', '')
    texto = texto.replace('"', '').replace("'", '').replace('“', '').replace('”', '')
    texto = texto.replace('.', '').replace('-', '')
    texto = texto.replace("\n", " ").replace("\r", " ").replace("\t", " ")

    # Quitar cualquier otro caracter especial (solo dejar letras, números y espacios)
    texto = re.sub(r'[^A-Za-z0-9ÁÉÍÓÚÑáéíóúñ ]', '', texto)

    # Quitar espacios dobles
    texto = re.sub(r'\s+', ' ', texto)

    # Si queda vacío después de limpiar, usar el valor por defecto
    if texto.strip() == "":
        return default

    return texto.strip()

def transform_movs_suscripciones_msp(movs_suscripciones_raw: pd.DataFrame) -> pd.DataFrame:
    """Transforma los movimientos de renta (MOVTOS_RENTA) de MicroSIP.

    Correcciones específicas aplicadas:

    * ``FECHA_MOVTO = '9999-12-24'`` → ``'2023-12-24'`` (fecha ficticia en BD).
    * ``FECHA_MOVTO = '0001-01-01'`` → ``NaN`` (fecha vacía en BD).
    * Convierte ``FECHA_MOVTO``, ``FECHA_COBRO``, ``FECHA_INI``, ``FECHA_FIN``
      a tipo ``date``.
    * Limpia ``MOTIVO_RECHAZO_COBRO`` con :func:`limpiar_campo`.
    * Normaliza espacios en todas las columnas de texto.

    Args:
        movs_suscripciones_raw (pd.DataFrame): DataFrame crudo de
            :func:`~extracts.extract_mov_suscripciones`.

    Returns:
        pd.DataFrame: DataFrame transformado.
    """
    print("Transformando datos de Suscripciones Microsip ...")
    # Copia el DataFrame original para evitar modificar los datos originales
    movs_suscripciones_stage = movs_suscripciones_raw.copy()
    movs_suscripciones_stage['FECHA_MOVTO'] = movs_suscripciones_stage['FECHA_MOVTO'].astype(str)
    movs_suscripciones_stage.loc[movs_suscripciones_stage['FECHA_MOVTO'] == '9999-12-24', 'FECHA_MOVTO'] = '2023-12-24'
    movs_suscripciones_stage.loc[movs_suscripciones_stage['FECHA_MOVTO'] == '0001-01-01', 'FECHA_MOVTO'] = np.nan
    for col in ["FECHA_MOVTO", "FECHA_COBRO", "FECHA_INI", "FECHA_FIN"]:
        if col in movs_suscripciones_stage.columns:
            movs_suscripciones_stage[col] = pd.to_datetime(movs_suscripciones_stage[col], errors="coerce").dt.date
    
     #Limpieza
    if 'MOTIVO_RECHAZO_COBRO' in movs_suscripciones_stage.columns:
        movs_suscripciones_stage['MOTIVO_RECHAZO_COBRO'] = movs_suscripciones_stage['MOTIVO_RECHAZO_COBRO'].apply(
        lambda x: limpiar_campo(x, "Sin motivo de rechazo de cobro")
    )
        
    # Limpieza de texto en todas las columnas string
    movs_suscripciones_stage = _limpiar_espacios(
        movs_suscripciones_stage
    )
    return movs_suscripciones_stage

def transform_partners_msp(partners_raw: pd.DataFrame) -> pd.DataFrame:
    """Transforma el catálogo de distribuidores/partners de MicroSIP.

    Transformaciones aplicadas:

    * Elimina comas de ``PARTNER`` y ``REGIONAL`` para evitar conflictos en CSV.
    * Asigna ``'Sin regional asignada'`` cuando ``REGIONAL`` está vacío.
    * Normaliza ``ESTADO``: ``'Distrito Federal'`` y ``'CDMX'`` → ``'Ciudad de México'``.
    * Agrega la columna ``PAIS`` con el valor constante ``'MX'``.

    Args:
        partners_raw (pd.DataFrame): DataFrame crudo de
            :func:`~extracts.extract_partners`.

    Returns:
        pd.DataFrame: DataFrame transformado.
    """
    print("Transformando datos de Partners Microsip ...")
    # Copia el DataFrame original para evitar modificar los datos originales
    partners_stage = partners_raw.copy()
    # Verifica si la columna 'REGIONAL' está vacía o contiene un valor vacío y asigna 'Sin regional asignada' en esos casos
    partners_stage['PARTNER'] = partners_stage['PARTNER'].astype(str).str.replace(',', '', regex=False)
    partners_stage['REGIONAL'] = partners_stage['REGIONAL'].astype(str).str.replace(',', '', regex=False)

    vacios = partners_stage['REGIONAL'].isnull() | (partners_stage['REGIONAL'] == '')
    partners_stage.loc[vacios, 'REGIONAL'] = 'Sin regional asignada'
    # Normaliza el valor de ESTADO si es 'Distrito Federal' o 'CDMX'
    partners_stage.loc[partners_stage['ESTADO'].isin(['Distrito Federal', 'CDMX']), 'ESTADO'] = 'Ciudad de México'

    # Agrega la columna PAIS con valor 'MX'
    partners_stage['PAIS'] = 'MX'
    return partners_stage

def transform_consultores_msp(consultores_raw: pd.DataFrame) -> pd.DataFrame:
    """Transforma el catálogo de consultores de MicroSIP.

    Transformaciones aplicadas:

    * Mapea ``ESTATUS_PIN``: ``'A'`` → ``'Activo'``, ``'I'`` → ``'Inactivo'``,
      ``'B'`` → ``'Baja'``.
    * Elimina caracteres especiales de ``CONSULTOR`` (comas, guiones, asteriscos, etc.).
    * Normaliza ``ESTADO``: ``'Distrito Federal'`` y ``'CDMX'`` → ``'Ciudad de México'``.
    * Agrega la columna ``PAIS`` con el valor constante ``'MX'``.

    Args:
        consultores_raw (pd.DataFrame): DataFrame crudo de
            :func:`~extracts.extract_consultores`.

    Returns:
        pd.DataFrame: DataFrame transformado.
    """
    print("Transformando datos de Consultores Microsip ...")
    # Copia el DataFrame original para evitar modificar los datos originales
    consultores_stage = consultores_raw.copy()
    
    # Transformar el campo ESTATUS_PIN
    estatus_map = {'A': 'Activo', 'I': 'Inactivo', 'B': 'Baja'}
    consultores_stage['ESTATUS_PIN'] = consultores_stage['ESTATUS_PIN'].replace(estatus_map)
    
    # Limpiar el campo CONSULTOR de caracteres especiales
    consultores_stage['CONSULTOR'] = consultores_stage['CONSULTOR'].replace('[,*-/]', '', regex=True)
    # Normaliza el valor de ESTADO si es 'Distrito Federal' o 'CDMX'
    consultores_stage.loc[consultores_stage['ESTADO'].isin(['Distrito Federal', 'CDMX']), 'ESTADO'] = 'Ciudad de México'

    # Agrega la columna PAIS con valor 'MX'
    consultores_stage['PAIS'] = 'MX'
    
    return consultores_stage

# FUNCIÓN DE TRANSFORMACIÓN DE DATOS DE PEDIDOS MICROSIP
def transform_pedidos_msp(pedidos_raw):
    """
    Transforma los datos de pedidos de Microsip.

    Parameters:
    modulos_raw (DataFrame): Los datos brutos de los pedidos de Microsip.

    Returns:
    DataFrame: Los datos transformados de los pedidos de Microsip.
    """
    print("Transformando datos de pedidos Microsip ...")
    pedidos_stage = pedidos_raw
        # Eliminar filas donde PEDIDO_ID es NaN
    if 'PEDIDO_ID' in pedidos_stage.columns:
        pedidos_stage = pedidos_stage.dropna(subset=['PEDIDO_ID'])
    
    # Rellenar valores nulos o vacíos en ORDEN_COMPRA, USO_CANDADO y FOLIO_DOCTO_VE
    if 'ORDEN_COMPRA' in pedidos_stage.columns:
        pedidos_stage['ORDEN_COMPRA'] = pedidos_stage['ORDEN_COMPRA'].replace([None, np.nan, ''], 'Sin registro')
    
    if 'USO_CANDADO' in pedidos_stage.columns:
        pedidos_stage['USO_CANDADO'] = pedidos_stage['USO_CANDADO'].fillna('Sin registro')
    
    if 'FOLIO_DOCTO_VE' in pedidos_stage.columns:
        pedidos_stage['FOLIO_DOCTO_VE'] = pedidos_stage['FOLIO_DOCTO_VE'].fillna('Sin folio')
    # --- Timestamp sin milisegundos ---
    #_to_timestamp_s(pedidos_stage, ['FECHA_HORA_CREACION','FECHA_HORA_ULT_MODIF'])
    for col in ["FECHA_HORA_CREACION","FECHA_HORA_ULT_MODIF"]:
        if col in pedidos_stage.columns:
            pedidos_stage[col] = pd.to_datetime(pedidos_stage[col], errors="coerce")

     #Limpieza
    if 'ORDEN_COMPRA' in pedidos_stage.columns:
        pedidos_stage['ORDEN_COMPRA'] = pedidos_stage['ORDEN_COMPRA'].apply(
            lambda x: limpiar_campo(x, "Sin registro")
        )
        
    return pedidos_stage

# FUNCIÓN DE TRANSFORMACIÓN DE DATOS DE PEDIDOS DET MICROSIP
def transform_pedidos_det_msp(pedidosdet_raw):
    """
    Transforma los datos de pedidos det de Microsip.

    Parameters:
    modulos_raw (DataFrame): Los datos brutos de los pedidos det de Microsip.

    Returns:
    DataFrame: Los datos transformados de los pedidos det de Microsip.
    """
    print("Transformando datos de pedidos det Microsip ...")
    pedidosdet_stage = pedidosdet_raw
    # Eliminar filas donde PEDIDO_DET_ID es NaN
    if 'PEDIDO_DET_ID' in pedidosdet_stage.columns:
        pedidosdet_stage = pedidosdet_stage.dropna(subset=['PEDIDO_DET_ID'])
    # Rellenar valores nulos o vacíos en VERSION_ACTUAL_ALIAS, VERSION_ORIGEN_ALIAS, TIPO_LICIENCIA_ORIGEN, USUARIOS_ORIGEN
    if 'VERSION_ACTUAL_ALIAS' in pedidosdet_stage.columns:
        pedidosdet_stage['VERSION_ACTUAL_ALIAS'] = pedidosdet_stage['VERSION_ACTUAL_ALIAS'].replace([None, np.nan, ''], 'Sin versión actual')
    
    if 'VERSION_ORIGEN_ALIAS' in pedidosdet_stage.columns:
        pedidosdet_stage['VERSION_ORIGEN_ALIAS'] = pedidosdet_stage['VERSION_ORIGEN_ALIAS'].replace([None, np.nan, ''], 'Sin versión origen')
    
    if 'TIPO_LICIENCIA_ORIGEN' in pedidosdet_stage.columns:
        pedidosdet_stage['TIPO_LICIENCIA_ORIGEN'] = pedidosdet_stage['TIPO_LICIENCIA_ORIGEN'].replace([None, np.nan, ''], 'Sin licencia origen')
    
    if 'USUARIOS_ORIGEN' in pedidosdet_stage.columns:
        pedidosdet_stage['USUARIOS_ORIGEN'] = pedidosdet_stage['USUARIOS_ORIGEN'].replace([None, np.nan, ''], 0)
    # --- Timestamp sin milisegundos ---
    #_to_timestamp_s(pedidosdet_stage, ['FECHA_HORA_CREACION','FECHA_HORA_ULT_MODIF'])
    for col in ["FECHA_HORA_CREACION","FECHA_HORA_ULT_MODIF"]:
        if col in pedidosdet_stage.columns:
            pedidosdet_stage[col] = pd.to_datetime(pedidosdet_stage[col], errors="coerce")

    return pedidosdet_stage


def _to_int_safe(x) -> int | float:
    """Convierte un valor a ``int`` de forma segura.

    Intenta convertir ``x`` → ``str`` → ``float`` → ``int``. Si la conversión
    falla (valor nulo, cadena vacía, no numérico) devuelve ``np.nan``.

    Args:
        x: Valor a convertir. Puede ser cualquier tipo escalar.

    Returns:
        int | float: Entero si la conversión fue exitosa, ``np.nan`` si falló.
    """
    try:
        return int(float(str(x).strip()))
    except Exception:
        return np.nan

def transform_cancelaciones_msp(cancelaciones_raw: pd.DataFrame) -> pd.DataFrame:
    """Transforma el historial de cancelaciones de suscripciones MicroSIP.

    Transformaciones aplicadas:

    * Limpieza profunda (con :func:`limpiar_campo`) de:
      ``COMENTARIOS_CANCELACION``, ``MOTIVO_RECHAZO_COBRO``, ``OBSERVACIONES``
      y los campos de nombre/distribuidor/regional/motivo.
    * Corrige un motivo de rechazo con encoding corrupto (ISO→UTF).
    * Convierte ``FECHA_CANCELACION``, ``FECHA_ACTIVACION``, ``VENCIMIENTO``
      a tipo ``date``.
    * Normaliza ``ESTADO``: ``'Distrito Federal'`` / ``'CDMX'`` → ``'Ciudad de México'``.
    * Asigna ``'Sin regional asignada'`` cuando ``REGIONAL`` está vacío.
    * Convierte ``NUM_MESES_MOV`` a entero con :func:`_to_int_safe`.
    * Deriva campos de calendario: ``ANIO_CANCELACION``, ``MES_CANCELACION``,
      ``DIA_CANCELACION``, ``mesleyenda``, ``trimestre``, ``semestre``.
    * Calcula ``antiguedad_cancelacion`` basada en ``DIAS_CANCELADA``:
      ``'1 a 15 días'``, ``'16 a 45 días'``, ``'46 días a 6 meses'``,
      ``'Más de 6 meses'``, ``'Otro'``.

    Args:
        cancelaciones_raw (pd.DataFrame): DataFrame crudo de
            :func:`~extracts.extract_cancelaciones`.

    Returns:
        pd.DataFrame: DataFrame transformado con los campos derivados añadidos.
    """
    print("Transformando datos de cancelaciones Microsip ...")
    cancelaciones_stage = cancelaciones_raw.copy()

    # Limpieza con defaults
    if 'COMENTARIOS_CANCELACION' in cancelaciones_stage.columns:
        cancelaciones_stage['COMENTARIOS_CANCELACION'] = cancelaciones_stage['COMENTARIOS_CANCELACION'].apply(
            lambda x: limpiar_campo(x, "Sin comentarios de cancelación")
        )
    if 'MOTIVO_RECHAZO_COBRO' in cancelaciones_stage.columns:
        cancelaciones_stage['MOTIVO_RECHAZO_COBRO'] = cancelaciones_stage['MOTIVO_RECHAZO_COBRO'].apply(
            lambda x: limpiar_campo(x, "Sin motivo de rechazo de cobro")
        )
    if 'OBSERVACIONES' in cancelaciones_stage.columns:
        cancelaciones_stage['OBSERVACIONES'] = cancelaciones_stage['OBSERVACIONES'].apply(
            lambda x: limpiar_campo(x, "Sin observaciones")
        )

    for col in ['NOMBRE_USUARIO','NOMBRE_DISTRIBUIDOR','REGIONAL','CIUDAD','ESTADO',
                'MOTIVO_CANCELACION','TIPO_CANCELACION','MODALIDAD','TIPO_SUSCRIPCION']:
        if col in cancelaciones_stage.columns:
            default = "Sin motivo de cancelación" if col == 'MOTIVO_CANCELACION' else ""
            cancelaciones_stage[col] = cancelaciones_stage[col].apply(lambda x: limpiar_campo(x, default))

    # Corrección específica
    cancelaciones_stage.loc[
        cancelaciones_stage['MOTIVO_RECHAZO_COBRO'] ==
        'No se recibiÃ³ el pago de renovaciÃ³n en los primeros 7 dÃ­as posteriores a la fecha de vencimiento de la suscripciÃ³n.',
        'MOTIVO_RECHAZO_COBRO'
    ] = 'No se recibió el pago de renovación en los primeros 7 días posteriores a la fecha de vencimiento de la suscripción.'

    # Fechas -> date
    for col in ["FECHA_CANCELACION", "FECHA_ACTIVACION", "VENCIMIENTO"]:
        if col in cancelaciones_stage.columns:
            cancelaciones_stage[col] = pd.to_datetime(cancelaciones_stage[col], errors="coerce").dt.date

    # Normaliza ESTADO DF/CDMX
    if 'ESTADO' in cancelaciones_stage.columns:
        cancelaciones_stage.loc[
            cancelaciones_stage['ESTADO'].isin(['Distrito Federal', 'CDMX']),
            'ESTADO'
        ] = 'Ciudad de México'

    # Regional vacía
    if 'REGIONAL' in cancelaciones_stage.columns:
        vacios = cancelaciones_stage['REGIONAL'].isnull() | (cancelaciones_stage['REGIONAL'] == '')
        cancelaciones_stage.loc[vacios, 'REGIONAL'] = 'Sin regional asignada'

    # NUM_MESES_MOV -> número
    if 'NUM_MESES_MOV' in cancelaciones_stage.columns:
        cancelaciones_stage['NUM_MESES_MOV'] = cancelaciones_stage['NUM_MESES_MOV'].apply(_to_int_safe)

    # Derivados de fecha requeridos
    fc = pd.to_datetime(cancelaciones_stage['FECHA_CANCELACION'], errors='coerce')
    cancelaciones_stage['ANIO_CANCELACION'] = fc.dt.year.astype('Int64')
    cancelaciones_stage['MES_CANCELACION']  = fc.dt.month.astype('Int64')
    cancelaciones_stage['DIA_CANCELACION']  = fc.dt.day.astype('Int64')

    nombres_mes = {
        1:'Enero',2:'Febrero',3:'Marzo',4:'Abril',5:'Mayo',6:'Junio',
        7:'Julio',8:'Agosto',9:'Septiembre',10:'Octubre',11:'Noviembre',12:'Diciembre'
    }
    cancelaciones_stage['mesleyenda'] = cancelaciones_stage['MES_CANCELACION'].map(nombres_mes)
    cancelaciones_stage['trimestre'] = ((cancelaciones_stage['MES_CANCELACION'] - 1) // 3 + 1).astype('Int64')
    cancelaciones_stage['semestre']  = (cancelaciones_stage['MES_CANCELACION'] <= 6).map({True:1, False:2}).astype('Int64')

    # Clasificación por DIAS_CANCELADA
    def _clas_antig(d):
        try:
            d = int(d)
        except Exception:
            return "Otro"
        if 1 <= d <= 15:   return "1 a 15 días"
        if 16 <= d <= 45:  return "16 a 45 días"
        if 46 <= d <= 180: return "46 días a 6 meses"
        if d > 180:        return "Más de 6 meses"
        return "Otro"

    cancelaciones_stage['antiguedad_cancelacion'] = cancelaciones_stage['DIAS_CANCELADA'].apply(_clas_antig)

    # Limpieza final (si tienes helper)
    cancelaciones_stage = _limpiar_espacios(cancelaciones_stage)

    return cancelaciones_stage

def transform_mods_suscripciones_msp(mods_suscripciones_raw):
    """
    Transforma los datos de módulos de Microsip.

    Parameters:
    modulos_raw (DataFrame): Los datos brutos de cancelaciones de suscripciones Microsip.

    Returns:
    DataFrame: Los datos transformados de cancelaciones de suscripciones Microsip.
    """
    print("Transformando datos de módulos en suscripción Microsip ...")
    mods_suscripciones_stage = mods_suscripciones_raw
    return mods_suscripciones_stage

def transform_detalle_clientes_suscripcion(detalle_clientes_suscripcion_raw):
    """
    Transforma los datos del detalle de clientes Microsip.

    Parameters:
    modulos_raw (DataFrame): Los datos brutos del detalle de clientes en suscripciones Microsip.

    Returns:
    DataFrame: Los datos transformados detalle de clientes en suscripciones Microsip.
    """
    print("Transformando datos del detalle de clientes en suscripciones Microsip ...")
    detalle_clientes_suscripcion_stage = detalle_clientes_suscripcion_raw
    detalle_clientes_suscripcion_stage['NOMBRE'] = detalle_clientes_suscripcion_stage['NOMBRE'].astype(str).str.replace(',', '', regex=False)
    detalle_clientes_suscripcion_stage['NOMBRE'] = detalle_clientes_suscripcion_stage['NOMBRE'].astype(str).str.replace('"', '', regex=False)
    detalle_clientes_suscripcion_stage['NOMBRE'] = detalle_clientes_suscripcion_stage['NOMBRE'].astype(str).str.replace('&', 'y', regex=False)
    for col in ["FECHA_CANCELACION", "FECHA_REACTIVACION", "FECHA_CANCELACION2"]:
        if col in detalle_clientes_suscripcion_stage.columns:
            detalle_clientes_suscripcion_stage[col] = pd.to_datetime(detalle_clientes_suscripcion_stage[col], errors="coerce")
    # Limpieza de texto en todas las columnas string
    detalle_clientes_suscripcion_stage = _limpiar_espacios(
        detalle_clientes_suscripcion_stage
    )
    return detalle_clientes_suscripcion_stage

def transform_mov_candados(mov_candados_raw):
    """
    Transforma los datos de movimientos de candados Microsip.

    Parameters:
    modulos_raw (DataFrame): Los datos brutos del detalle de clientes en suscripciones Microsip.

    Returns:
    DataFrame: Los datos transformados de movimientos de candados Microsip.
    """
    print("Transformando datos de movimientos de candados Microsip ...")
    mov_candados_stage = mov_candados_raw
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace('"', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace(',', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace('&', 'y', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace(';', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace('" ', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace(' "', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace(';', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace('(', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace(')', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace('´', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace('|', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace('.', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace('{', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace('}', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace('=', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace('/', '', regex=False)
    mov_candados_stage['NOTAS'] = mov_candados_stage['NOTAS'].astype(str).str.replace('', '', regex=False)
    # Limpieza de texto en todas las columnas string
    mov_candados_stage = _limpiar_espacios(
        mov_candados_stage
    )
    return mov_candados_stage

# ------------ DESEMEPEÑO DE MERCADO NUEVO MSP -----------------

def _normalize_cols_upper(df: pd.DataFrame) -> pd.DataFrame:
    """Convierte todos los nombres de columnas a mayúsculas y elimina espacios.

    Útil para garantizar uniformidad antes de hacer merges entre DataFrames
    provenientes de distintas fuentes.

    Args:
        df (pd.DataFrame): DataFrame cuyos nombres de columna se normalizarán.

    Returns:
        pd.DataFrame: El mismo DataFrame con los nombres de columna en mayúsculas.
            Si ``df`` es ``None`` o está vacío, lo devuelve sin modificar.
    """
    if df is not None and not df.empty:
        df.columns = [str(c).strip().upper() for c in df.columns]
    return df

def _build_pin_estatus_lookup(consultores_stage: pd.DataFrame) -> pd.DataFrame:
    """Construye una tabla de búsqueda de PIN y estatus por distribuidor.

    Aplica la siguiente prioridad al seleccionar el consultor representativo
    de cada distribuidor:

    1. **Titular** (``ROL == 'titular'``): primera aparición.
    2. **Consultor** (``ROL == 'consultor'``): si no hay titular.
    3. **Cualquiera**: cualquier colaborador disponible como último recurso.

    Args:
        consultores_stage (pd.DataFrame): DataFrame transformado de consultores
            con las columnas ``DISTRIBUIDOR_ID``, ``PIN``, ``ESTATUS_PIN``, ``ROL``.

    Returns:
        pd.DataFrame: DataFrame con las columnas:

        - ``DISTRIBUIDOR_ID``: Identificador del distribuidor.
        - ``PartnerPIN``: Número PIN del consultor representativo.
        - ``EstatusPin``: Estatus del PIN (``'Activo'``, ``'Inactivo'``,
          ``'Baja'``, ``'Sin estatus'``).

        Si ``consultores_stage`` es ``None``, está vacío o falta alguna columna
        requerida, devuelve un DataFrame vacío con las mismas columnas.
    """
    cols_req = {'DISTRIBUIDOR_ID', 'PIN', 'ESTATUS_PIN', 'ROL'}
    if consultores_stage is None or consultores_stage.empty or not cols_req.issubset(set(consultores_stage.columns)):
        return pd.DataFrame(columns=['DISTRIBUIDOR_ID', 'PartnerPIN', 'EstatusPin'])

    df = consultores_stage.copy()
    df['ROL'] = df['ROL'].astype(str)
    df['PIN'] = pd.to_numeric(df['PIN'], errors='coerce')  # NaN si no hay PIN

    def _pick_first(role_filter=None):
        d = df
        if role_filter is not None:
            d = d[d['ROL'].str.strip().str.lower() == role_filter]
        d = (d.sort_values(['DISTRIBUIDOR_ID'])
               .drop_duplicates('DISTRIBUIDOR_ID'))[['DISTRIBUIDOR_ID','PIN','ESTATUS_PIN']]
        return d.rename(columns={'PIN':'PartnerPIN','ESTATUS_PIN':'EstatusPin'})

    titular    = _pick_first('titular')
    consultor  = _pick_first('consultor')
    cualquiera = _pick_first(None)

    # Merge por prioridad
    res = titular.copy()
    res = res.merge(consultor, on='DISTRIBUIDOR_ID', how='outer', suffixes=('', '_cons'))
    res['PartnerPIN'] = res['PartnerPIN'].combine_first(res['PartnerPIN_cons'])
    res['EstatusPin'] = res['EstatusPin'].combine_first(res['EstatusPin_cons'])
    res.drop(columns=[c for c in res.columns if c.endswith('_cons')], inplace=True)

    res = res.merge(cualquiera, on='DISTRIBUIDOR_ID', how='outer', suffixes=('', '_any'))
    res['PartnerPIN'] = res['PartnerPIN'].combine_first(res['PartnerPIN_any'])
    res['EstatusPin'] = res['EstatusPin'].combine_first(res['EstatusPin_any'])
    res.drop(columns=[c for c in res.columns if c.endswith('_any')], inplace=True)

    res['EstatusPin'] = res['EstatusPin'].fillna('Sin estatus')
    res['PartnerPIN'] = res['PartnerPIN'].fillna('')  
    return res[['DISTRIBUIDOR_ID','PartnerPIN','EstatusPin']]


class PersMovtoRenta:
    """Persistencia de movimientos de renta para el cálculo de desempeño.

    Encapsula la consulta que recupera los movimientos de renta pagados en
    un rango de fechas e incluye el indicador ``ES_PRIMER_PAGO`` para
    identificar si ese cobro es la primera renovación de la suscripción.

    Atributos:
        db (:class:`~database.FirebirdDB`): Conexión activa a Firebird.
    """

    def __init__(self, db) -> None:
        """Inicializa la instancia con la conexión a Firebird.

        Args:
            db (:class:`~database.FirebirdDB`): Instancia de FirebirdDB
                ya conectada.
        """
        self.db = db

    def recuperar_movtos_pagados_por_periodo(
        self, fecha_ini, fecha_fin
    ) -> tuple[pd.DataFrame, list | None]:
        """Recupera los movimientos de renta cobrados en el periodo indicado.

        Filtra movimientos con ``ESTATUS_MOVTO = 'A'``, ``ESTATUS_PROCESO = 'A'``
        y con folio de factura o agrupador definido. Agrega el campo
        ``ES_PRIMER_PAGO`` (``'SI'``/``'NO'``) usando una subconsulta EXISTS.

        Args:
            fecha_ini (date): Fecha de inicio del rango (``FECHA_COBRO >=``).
            fecha_fin (date): Fecha de fin del rango (``FECHA_COBRO <=``).

        Returns:
            tuple: Par ``(df_movtos, cols)`` donde:

            - ``df_movtos`` (pd.DataFrame): Movimientos del periodo con las
              columnas ``MOVTO_RENTA_ID``, ``SUSCRIPCION_ID``, ``FECHA``,
              ``FECHA_COBRO``, ``USUARIO_ID``, ``CANDADO_ID``, ``MOVTO_ID``,
              ``DISTRIBUIDOR_ID``, ``USO``, ``FECHA_HORA_CREACION``,
              ``ES_PRIMER_PAGO``.
            - ``cols`` (list[str] | None): Nombres de columnas; ``None`` si la
              consulta no devolvió resultados.
        """
        sql = """
        SELECT MR.MOVTO_RENTA_ID, MR.SUSCRIPCION_ID, MR.FECHA, MR.FECHA_COBRO,
               S.USUARIO_ID, S.CANDADO_ID, MR.MOVTO_ID, M.DISTRIBUIDOR_ID, C.USO,
               M.FECHA_HORA_CREACION,
               CASE 
                 WHEN EXISTS(
                   SELECT 1 FROM MOVTOS_RENTA x 
                   WHERE x.SUSCRIPCION_ID=MR.SUSCRIPCION_ID
                     AND x.IMPORTE>0 
                     AND x.ESTATUS_MOVTO='A' 
                     AND x.ESTATUS_PROCESO='A' 
                     AND x.FACTURA_MSP_FOLIO IS NOT NULL 
                     AND x.FECHA<=MR.FECHA 
                     AND x.MOVTO_RENTA_ID<>MR.MOVTO_RENTA_ID
                 ) THEN 'NO' ELSE 'SI'
               END AS ES_PRIMER_PAGO
        FROM MOVTOS_RENTA MR
        JOIN SUSCRIPCIONES S ON S.SUSCRIPCION_ID = MR.SUSCRIPCION_ID
        JOIN MOVTOS M ON M.MOVTO_ID = MR.MOVTO_ID
        JOIN CANDADOS C ON C.CANDADO_ID = S.CANDADO_ID
        WHERE MR.FECHA_COBRO BETWEEN ? AND ?
          AND MR.ESTATUS_MOVTO = 'A'
          AND MR.ESTATUS_PROCESO = 'A'
          AND (MR.FACTURA_MSP_FOLIO IS NOT NULL OR MR.MOVTO_RENTA_AGRUPADOR_ID IS NOT NULL)
          AND MR.MOVTO_ID IS NOT NULL
        """
        rows, cols = self.db.execute_query_ntb_params(sql, (fecha_ini, fecha_fin))
        df = pd.DataFrame(rows, columns=cols) if rows else pd.DataFrame(columns=cols or [])
        return df, cols

class PersDesempenoDistribuidores:
    """Calculador de indicadores de desempeño de mercado nuevo por distribuidor.

    Genera el dataset mensual **DesempenoMercadoNuevo** con los indicadores:

    * Clientes nuevos (renta y propiedad) por distribuidor.
    * Candados nuevos (renta y propiedad) por distribuidor.
    * Módulos nuevos (renta y propiedad) por distribuidor.
    * Zona/Regional derivada de la jerarquía de distribuidores.
    * ``ALTA_SAC``, ``PartnerPIN`` y ``EstatusPin`` enriquecidos desde los
      datasets de soporte.

    La clase usa caché interno (diccionarios) para evitar consultas repetidas
    a Firebird por el mismo usuario/candado durante el procesamiento de un mes.

    Atributos:
        db (:class:`~database.FirebirdDB`): Conexión activa a Firebird.
    """

    def __init__(self, db) -> None:
        """Inicializa la instancia con la conexión a Firebird.

        Args:
            db (:class:`~database.FirebirdDB`): Instancia de FirebirdDB
                ya conectada.
        """
        self.db = db

    def es_usuario_nuevo(self, usuario_id, movtos_df: pd.DataFrame, fecha_ini) -> bool:
        """Determina si un usuario es nuevo en el periodo dado.

        Un usuario se considera nuevo si **todas** sus suscripciones de tipo
        ``'SI'`` (Módulos) tuvieron su primer pago dentro del periodo, es
        decir, no tienen historial de cobro anterior a ``fecha_ini``.

        Args:
            usuario_id: Identificador del usuario a evaluar.
            movtos_df (pd.DataFrame): DataFrame de movimientos del periodo
                con la columna ``ES_PRIMER_PAGO``.
            fecha_ini (date): Fecha de inicio del periodo.

        Returns:
            bool: ``True`` si el usuario es nuevo en el periodo.
        """
        sql = """
        SELECT S.SUSCRIPCION_ID, S.ESTATUS,
               (SELECT FIRST 1 MR.FECHA_COBRO
                FROM MOVTOS_RENTA MR
                WHERE MR.TIPO='R' AND MR.SUSCRIPCION_ID=S.SUSCRIPCION_ID
                ORDER BY MR.MOVTO_RENTA_ID ASC) AS FECHA_RENOVACION
        FROM SUSCRIPCIONES S
        WHERE S.USUARIO_ID = ?
          AND S.TIPO_SUSCRIPCION = 'SI'
        """
        rows, cols = self.db.execute_query_ntb_params(sql, (usuario_id,))
        if not rows:
            return False
        sus_df = pd.DataFrame(rows, columns=cols)
        n_sus = len(sus_df)
        if n_sus == 1:
            return True
        pagos = movtos_df.loc[
            (movtos_df['ES_PRIMER_PAGO'] == 'SI') &
            (movtos_df['USUARIO_ID'] == usuario_id)
        ]
        if n_sus == len(pagos):
            return True
        no_renovadas = sus_df[
            sus_df['ESTATUS'].isin(['A','F','C']) &
            (pd.to_datetime(sus_df['FECHA_RENOVACION']) < pd.to_datetime(fecha_ini))
        ]
        return no_renovadas.empty

    def es_candado_nuevo(self, candado_id, distrib_id) -> bool:
        """Determina si un candado fue dado de alta por el distribuidor indicado.

        Verifica si existe algún movimiento de tipo alta (``TIPO IN (2,4,7,11)``)
        no cancelado para el candado/distribuidor, lo que indica que el candado
        es nuevo para ese distribuidor en cualquier momento del historial.

        Args:
            candado_id: Identificador del candado.
            distrib_id: Identificador del distribuidor.

        Returns:
            bool: ``True`` si el candado tiene movimientos de alta del distribuidor.
        """
        sql = """
        SELECT FIRST 1 MOVTO_ID
        FROM MOVTOS
        WHERE TIPO IN (2,4,7,11)
          AND CANDADO_ID = ?
          AND DISTRIBUIDOR_ID = ?
          AND CANCELADO = 'N'
        """
        rows, _ = self.db.execute_query_ntb_params(sql, (candado_id, distrib_id))
        return bool(rows and rows[0][0] is not None)

    def recuperar_num_modulos_nuevos_renta_primer_pago(
        self, candado_id, fecha_creacion, distrib_id, movto_id
    ) -> int:
        """Calcula módulos nuevos de renta para el movimiento de primer pago.

        Suma los módulos de renta agregados (``TIPO_TRAN='A'``) menos los
        dados de baja (``TIPO_TRAN='D'``) en el movimiento indicado, filtrando
        por candados de renta (``USO='r'``) creados hasta ``fecha_creacion``.

        Args:
            candado_id: Identificador del candado.
            fecha_creacion: Fecha de creación del movimiento (filtro ``<=``).
            distrib_id: Identificador del distribuidor.
            movto_id: Identificador del movimiento específico.

        Returns:
            int: Número de módulos nuevos de renta (mínimo 0).
        """
        sql = """
        SELECT SUM(
          CASE WHEN C.USO='r'
               THEN CASE WHEN D.TIPO_TRAN='A' THEN 1 ELSE -1 END
               ELSE 0 END
        ) AS NUM_MODULOS_NUEVOS_RENTA
        FROM MOVTOS M
        JOIN MOVTOS_DET D ON D.MOVTO_ID=M.MOVTO_ID
        JOIN CANDADOS C ON C.CANDADO_ID=M.CANDADO_ID AND C.USO='r'
        WHERE M.CANDADO_ID=? 
          AND M.DISTRIBUIDOR_ID=?
          AND M.FECHA_HORA_CREACION <= ?
          AND M.MOVTO_ID IN (
            SELECT M2.MOVTO_ID FROM MOVTOS M2 WHERE M2.MOVTO_ID=?
          )
          AND M.CANCELADO='N'
          AND ((M.TIPO IN (1,2,12,13) AND D.TIPO_TRAN='A') OR D.TIPO_TRAN='D')
        """
        rows, _ = self.db.execute_query_ntb_params(sql, (candado_id, distrib_id, fecha_creacion, movto_id))
        val = int(rows[0][0] or 0) if rows else 0
        return max(val, 0)

    def recuperar_num_modulos_nuevos_renta(self, movto_id) -> int:
        """Calcula los módulos nuevos de renta para un movimiento dado.

        Suma los módulos de renta agregados (``TIPO_TRAN='A'``) menos los
        dados de baja (``TIPO_TRAN='D'``) en el movimiento indicado.

        Args:
            movto_id: Identificador del movimiento de candado.

        Returns:
            int: Número neto de módulos nuevos de renta.
        """
        sql = """
        SELECT SUM(
          CASE WHEN C.USO='r'
               THEN CASE WHEN D.TIPO_TRAN='A' THEN 1 ELSE -1 END
               ELSE 0 END
        ) AS NUM_MODULOS_NUEVOS_RENTA
        FROM MOVTOS M
        JOIN MOVTOS_DET D ON D.MOVTO_ID=M.MOVTO_ID
        JOIN CANDADOS C ON C.CANDADO_ID=M.CANDADO_ID AND C.USO='r'
        WHERE M.MOVTO_ID=?
          AND M.CANCELADO='N'
          AND ((M.TIPO IN (1,2,12) AND D.TIPO_TRAN='A') OR D.TIPO_TRAN='D')
        """
        rows, _ = self.db.execute_query_ntb_params(sql, (movto_id,))
        return int(rows[0][0] or 0) if rows else 0

    def get_detalle_clientes_nuevos_renta(
        self,
        fecha_ini,
        fecha_fin,
        val_modulo_stage: pd.DataFrame,
        modulos_stage: pd.DataFrame,
    ) -> pd.DataFrame:
        """Genera el detalle de clientes nuevos en renta para el periodo.

        Identifica los usuarios que realizaron su primer pago (``ES_PRIMER_PAGO='SI'``)
        en el periodo y verifica que sean nuevos con :meth:`es_usuario_nuevo`.
        Enriquece con el número y nombres de módulos contratados.

        Args:
            fecha_ini (date): Inicio del periodo.
            fecha_fin (date): Fin del periodo.
            val_modulo_stage (pd.DataFrame): Dataset transformado de valor de módulo.
            modulos_stage (pd.DataFrame): Dataset transformado de módulos.

        Returns:
            pd.DataFrame: DataFrame con las columnas ``USUARIO_ID``,
                ``DISTRIBUIDOR_ID``, ``FECHA_COBRO``, ``NumModulosContratados``,
                ``TotalValorModulo``, ``ModulosContratados``.
        """
        pers_mov = PersMovtoRenta(self.db)
        df_movtos, cols = pers_mov.recuperar_movtos_pagados_por_periodo(fecha_ini, fecha_fin)
        if cols is None or df_movtos is None or df_movtos.empty:
            return pd.DataFrame(columns=[
                'USUARIO_ID','DISTRIBUIDOR_ID','FECHA_COBRO',
                'NumModulosContratados','TotalValorModulo','ModulosContratados'
            ])
        df_movtos.columns = [c.strip().upper() for c in cols]

        df_fp = df_movtos[(df_movtos['ES_PRIMER_PAGO']=='SI') & (df_movtos['USO']=='r')]
        detalle = []
        for _, r in df_fp.iterrows():
            uid, did = r['USUARIO_ID'], r['DISTRIBUIDOR_ID']
            if self.es_usuario_nuevo(uid, df_movtos, fecha_ini):
                detalle.append({'USUARIO_ID':uid,'DISTRIBUIDOR_ID':did,'FECHA_COBRO':r['FECHA_COBRO']})
        df_det = pd.DataFrame(detalle).drop_duplicates(['USUARIO_ID','DISTRIBUIDOR_ID'])
        if df_det.empty:
            return df_det.assign(NumModulosContratados=0,TotalValorModulo=0,ModulosContratados='')

        agg_r = val_modulo_stage.groupby('USUARIO_ID').agg(
            NumModulosContratados=('SISTEMA_ID','nunique'),
            TotalValorModulo=('VALORMODULO','sum')
        ).reset_index()
        df_det = df_det.merge(agg_r, on='USUARIO_ID', how='left')
        df_det['NumModulosContratados'] = df_det['NumModulosContratados'].fillna(0).astype(int)
        df_det['TotalValorModulo'] = df_det['TotalValorModulo'].fillna(0)
        names = (val_modulo_stage
                 .merge(modulos_stage[['SISTEMA_ID','MODULO']], on='SISTEMA_ID', how='left')
                 .groupby('USUARIO_ID')['MODULO']
                 .agg(lambda ms: ', '.join(sorted(set(ms))))
                 .reset_index().rename(columns={'MODULO':'ModulosContratados'}))
        df_det = df_det.merge(names, on='USUARIO_ID', how='left')
        df_det['ModulosContratados'] = df_det['ModulosContratados'].fillna('')
        return df_det.sort_values(['DISTRIBUIDOR_ID','USUARIO_ID']).reset_index(drop=True)

    def get_detalle_clientes_nuevos_propiedad(
        self,
        fecha_ini,
        fecha_fin,
        val_modulo_stage: pd.DataFrame,
        modulos_stage: pd.DataFrame,
    ) -> pd.DataFrame:
        """Genera el detalle de clientes nuevos en propiedad para el periodo.

        Usa el procedimiento almacenado ``USUARIOS_NUEVOS_PER`` de Firebird
        filtrando candados de tipo propiedad (``USO='N'``). Enriquece con el
        número y nombres de módulos contratados.

        Args:
            fecha_ini (date): Inicio del periodo.
            fecha_fin (date): Fin del periodo.
            val_modulo_stage (pd.DataFrame): Dataset transformado de valor de módulo.
            modulos_stage (pd.DataFrame): Dataset transformado de módulos.

        Returns:
            pd.DataFrame: DataFrame con las columnas ``USUARIO_ID``,
                ``DISTRIBUIDOR_ID``, ``FECHA_REGISTRO``, ``NumModulosContratados``,
                ``TotalValorModulo``, ``ModulosContratados``.
        """
        sql = """
        SELECT P.DISTRIBUIDOR_ID, P.USUARIO_ID, P.FECHA_PROG
        FROM USUARIOS_NUEVOS_PER(?, ?, 0, 'S') P
        JOIN CANDADOS C ON C.CANDADO_ID=P.CANDADO_ID AND C.USO='N'
        ORDER BY P.USUARIO_ID, P.FECHA_PROG
        """
        rows, cols = self.db.execute_query_ntb_params(sql, (fecha_ini, fecha_fin))
        if cols is None or not rows:
            return pd.DataFrame(columns=[
                'USUARIO_ID','DISTRIBUIDOR_ID','FECHA_REGISTRO',
                'NumModulosContratados','TotalValorModulo','ModulosContratados'
            ])
        df_u = pd.DataFrame(rows, columns=[c.strip().upper() for c in cols])
        df_det = df_u.drop_duplicates(['USUARIO_ID','DISTRIBUIDOR_ID'])
        df_det.rename(columns={'FECHA_PROG':'FECHA_REGISTRO'}, inplace=True)
        agg_p = val_modulo_stage.groupby('USUARIO_ID').agg(
            NumModulosContratados=('SISTEMA_ID','nunique'),
            TotalValorModulo=('VALORMODULO','sum')
        ).reset_index()
        df_det = df_det.merge(agg_p, on='USUARIO_ID', how='left')
        df_det['NumModulosContratados'] = df_det['NumModulosContratados'].fillna(0).astype(int)
        df_det['TotalValorModulo'] = df_det['TotalValorModulo'].fillna(0)
        names = (val_modulo_stage
                 .merge(modulos_stage[['SISTEMA_ID','MODULO']], on='SISTEMA_ID', how='left')
                 .groupby('USUARIO_ID')['MODULO']
                 .agg(lambda ms: ', '.join(sorted(set(ms))))
                 .reset_index().rename(columns={'MODULO':'ModulosContratados'}))
        df_det = df_det.merge(names, on='USUARIO_ID', how='left')
        df_det['ModulosContratados'] = df_det['ModulosContratados'].fillna('')
        return df_det.sort_values(['DISTRIBUIDOR_ID','USUARIO_ID']).reset_index(drop=True)

    def get_desempeno_mensual(
        self,
        start_period: pd.Timestamp,
        end_period: pd.Timestamp,
        recuperar_regional: bool,
        val_modulo_stage: pd.DataFrame,
        modulos_stage: pd.DataFrame,
        partners_stage: pd.DataFrame,
        consultores_stage: pd.DataFrame,
    ) -> pd.DataFrame:
        """Genera el DataFrame mensual de desempeño de mercado nuevo.

        Itera mes a mes dentro del rango ``[start_period, end_period]``,
        obtiene los indicadores de cada mes con :meth:`get_desempeno_distribuidores`
        y los concatena en un único DataFrame. Luego enriquece con:

        * ``ALTA_SAC``, ``Ciudad_Partner``, ``Estado`` desde ``partners_stage``.
        * ``PartnerPIN`` y ``EstatusPin`` desde ``consultores_stage`` usando
          la prioridad Titular → Consultor → Cualquiera (ver
          :func:`_build_pin_estatus_lookup`).
        * Limpieza de texto en ``Partner``, ``Zona``, ``Ciudad_Partner``,
          ``Estado`` y ``EstatusPin``.
        * Campos de calendario derivados: ``Año``, ``Num Mes``, ``Mes Leyenda``,
          ``Trimestre``, ``Semestre``.

        Args:
            start_period (pd.Timestamp): Inicio del rango mensual.
            end_period (pd.Timestamp): Fin del rango mensual.
            recuperar_regional (bool): Si ``True``, calcula la columna ``Zona``
                resolviendo la jerarquía de distribuidores.
            val_modulo_stage (pd.DataFrame): Dataset transformado de valor de módulo.
            modulos_stage (pd.DataFrame): Dataset transformado de módulos.
            partners_stage (pd.DataFrame): Dataset transformado de partners.
            consultores_stage (pd.DataFrame): Dataset transformado de consultores.

        Returns:
            pd.DataFrame: DataFrame con columnas base (Mes, Año, Semestre, Trimestre,
                Num Mes, Mes Leyenda, ID del Partner, Partner, Ciudad_Partner, Estado)
                más columnas opcionales (ALTA_SAC, PartnerPIN, EstatusPin) y los
                indicadores numéricos de mercado nuevo.
        """
        months = pd.date_range(start=start_period, end=end_period, freq='MS')
        lista = []
        for ms in months:
            month_start = ms.date()
            month_end = (ms + MonthEnd(1)).date()
            df_mes = self.get_desempeno_distribuidores(
                month_start, month_end, recuperar_regional,
                val_modulo_stage, modulos_stage
            )
            df_mes['Mes'] = ms.strftime('%Y-%m')
            lista.append(df_mes)
            
        df_mensual = pd.concat(lista, ignore_index=True)
        
        partner_cols = ['DISTRIBUIDOR_ID', 'CIUDAD_PARTNER', 'ESTADO']
        if 'ALTA_SAC' in partners_stage.columns:
            partner_cols.append('ALTA_SAC')
        
        df_mensual = df_mensual.merge(
            partners_stage[partner_cols],
            left_on='ID del Partner',
            right_on='DISTRIBUIDOR_ID',
            how='left'
        ).drop(columns=['DISTRIBUIDOR_ID'])
        
        df_mensual = df_mensual.rename(columns={
            'CIUDAD_PARTNER': 'Ciudad_Partner',
            'ESTADO': 'Estado'
        })
        
        pin_lookup = _build_pin_estatus_lookup(consultores_stage)
        if not pin_lookup.empty:
            df_mensual = df_mensual.merge(
                pin_lookup,
                left_on='ID del Partner',
                right_on='DISTRIBUIDOR_ID',
                how='left'
            ).drop(columns=['DISTRIBUIDOR_ID'])
        else:
            df_mensual['PartnerPIN'] = ''
            df_mensual['EstatusPin'] = 'Sin estatus'
            
        for col in ['Partner', 'Zona', 'Ciudad_Partner', 'Estado', 'EstatusPin']:
            if col in df_mensual.columns:
                df_mensual[col] = df_mensual[col].apply(limpiar_campo)
        
        # --- Derivados de Mes: Año, Num Mes, Mes Leyenda, Trimestre, Semestre ---
        df_mensual['MesDate'] = pd.to_datetime(df_mensual['Mes'] + '-01', format='%Y-%m-%d', errors='coerce')
        df_mensual['Año'] = df_mensual['MesDate'].dt.year
        df_mensual['Num Mes'] = df_mensual['MesDate'].dt.month
        
        _nombres_mes_es = {
        1: 'Enero', 2: 'Febrero', 3: 'Marzo', 4: 'Abril',
        5: 'Mayo', 6: 'Junio', 7: 'Julio', 8: 'Agosto',
        9: 'Septiembre', 10: 'Octubre', 11: 'Noviembre', 12: 'Diciembre'
        }
        df_mensual['Mes Leyenda'] = df_mensual['Num Mes'].map(_nombres_mes_es)

        # Trimestre: 1..4 ; Semestre: 1..2
        df_mensual['Trimestre'] = ((df_mensual['Num Mes'] - 1) // 3 + 1).astype(int)
        df_mensual['Semestre']  = (df_mensual['Num Mes'] <= 6).map({True:1, False:2}).astype(int)
        
        base = ['Mes', 'Año', 'Semestre', 'Trimestre', 'Num Mes', 'Mes Leyenda',
        'ID del Partner', 'Partner', 'Ciudad_Partner', 'Estado']
        extras = []
        if 'ALTA_SAC' in df_mensual.columns: extras.append('ALTA_SAC')
        if 'PartnerPIN' in df_mensual.columns: extras.append('PartnerPIN')
        if 'EstatusPin' in df_mensual.columns: extras.append('EstatusPin')
        resto = [c for c in df_mensual.columns if c not in set(base + extras)]
        return df_mensual[base + extras + resto]

    def get_desempeno_distribuidores(
        self,
        fecha_ini,
        fecha_fin,
        recuperar_regional: bool,
        val_modulo_stage: pd.DataFrame,
        modulos_stage: pd.DataFrame,
    ) -> pd.DataFrame:
        """Calcula los indicadores de desempeño de todos los distribuidores para un mes.

        Para cada distribuidor calcula:

        * ``NumUsuariosNuevosPropiedad`` / ``NumUsuariosNuevosRenta``.
        * ``NumCandadosNuevosPropiedad`` / ``NumCandadosNuevosRenta``.
        * ``NumModulosNuevosPropiedad`` / ``NumModulosNuevosRenta``.
        * Totales: ``Total clientes nuevos``, ``Total candados nuevos``,
          ``Total módulos nuevos``.
        * ``Zona``: Regional resuelta recorriendo la jerarquía de distribuidores
          (solo si ``recuperar_regional=True``).

        Usa caché interno de resultados para evitar consultas repetidas a
        Firebird por el mismo usuario, candado o movimiento durante el
        procesamiento del mes.

        Args:
            fecha_ini (date): Inicio del mes a calcular.
            fecha_fin (date): Fin del mes a calcular.
            recuperar_regional (bool): Si ``True``, calcula la columna ``Zona``.
            val_modulo_stage (pd.DataFrame): Dataset transformado de valor de módulo.
            modulos_stage (pd.DataFrame): Dataset transformado de módulos.

        Returns:
            pd.DataFrame: DataFrame con una fila por distribuidor y columnas
                ``ID del Partner``, ``Partner``, ``Zona`` más los indicadores
                numéricos renombrados para presentación.
        """
        sql = """
        SELECT D.DISTRIBUIDOR_ID, D.NOMBRE, D.DISTRIBUIDOR_PADRE_ID,
               CASE WHEN D.USUARIO_WEB IS NULL OR D.USUARIO_WEB='' THEN 0 ELSE 1 END AS TIENE_USUARIO_WEB,
               D.REGIONAL_MATRIZ, D.TIPO
        FROM DISTRIBUIDORES D
        """
        rows, cols = self.db.execute_query_ntb_params(sql)
        df = pd.DataFrame(rows, columns=cols).rename(columns={
            'DISTRIBUIDOR_ID':'DistribuidorId',
            'NOMBRE':'Partner',
            'DISTRIBUIDOR_PADRE_ID':'DistribuidorPadreId',
            'TIENE_USUARIO_WEB':'TieneUsuarioWeb',
            'REGIONAL_MATRIZ':'RegionalMatriz',
            'TIPO':'Tipo'
        })

        for col in ['NumUsuariosNuevosPropiedad','NumUsuariosNuevosRenta',
                    'NumCandadosNuevosPropiedad','NumCandadosNuevosRenta',
                    'NumModulosNuevosPropiedad','NumModulosNuevosRenta']:
            df[col] = 0

        sql_u = """
        SELECT P.DISTRIBUIDOR_ID, P.USUARIO_ID, C.USO
        FROM USUARIOS_NUEVOS_PER(?, ?, 0, 'S') P
        JOIN CANDADOS C ON C.CANDADO_ID=P.CANDADO_ID AND C.USO='N'
        ORDER BY P.USUARIO_ID, P.FECHA_PROG
        """
        rows, cols = self.db.execute_query_ntb_params(sql_u, (fecha_ini, fecha_fin))
        if rows:
            df_u = pd.DataFrame(rows, columns=cols).drop_duplicates('USUARIO_ID')
            for _, r in df_u.iterrows():
                did, uso = r['DISTRIBUIDOR_ID'], r['USO']
                if uso == 'N':
                    df.loc[df['DistribuidorId']==did, 'NumUsuariosNuevosPropiedad'] += 1
                else:
                    df.loc[df['DistribuidorId']==did, 'NumUsuariosNuevosRenta'] += 1

        sql_c = """
        SELECT P.DISTRIBUIDOR_ID,
               SUM(CASE WHEN C.USO<>'r' THEN 1 ELSE 0 END) AS NUM_CANDADOS_NUEVOS_PROPIEDAD
        FROM CANDADOS_NUEVOS_PER(?, ?, 0, 'S') P
        JOIN CANDADOS C ON C.CANDADO_ID=P.CANDADO_ID AND C.USO='N'
        GROUP BY 1
        """
        rows, cols = self.db.execute_query_ntb_params(sql_c, (fecha_ini, fecha_fin))
        if rows:
            df_c = pd.DataFrame(rows, columns=cols)
            for _, r in df_c.iterrows():
                did, val = r['DISTRIBUIDOR_ID'], int(r['NUM_CANDADOS_NUEVOS_PROPIEDAD'] or 0)
                df.loc[df['DistribuidorId']==did,'NumCandadosNuevosPropiedad'] = val

        sql_m = """
        SELECT M.DISTRIBUIDOR_ID,
               SUM(
                 CASE WHEN C.USO='N'
                      THEN CASE WHEN D.TIPO_TRAN='A' THEN 1 WHEN D.TIPO_TRAN='D' THEN -1 ELSE 0 END
                      ELSE 0 END
               ) AS NUM_MODULOS_NUEVOS_PROPIEDAD
        FROM MOVTOS M
        JOIN MOVTOS_DET D ON D.MOVTO_ID=M.MOVTO_ID
           AND M.FECHA BETWEEN ? AND ?
           AND M.CANCELADO='N'
           AND ((M.TIPO IN (1,2,12) AND D.TIPO_TRAN='A') OR D.TIPO_TRAN='D')
        JOIN CANDADOS C ON C.CANDADO_ID=M.CANDADO_ID AND C.USO='N'
        WHERE M.MOVTO_ID NOT IN (SELECT MOVTO_ID FROM TRANSFORMACIONES_MOVTOS)
        GROUP BY 1
        """
        rows, cols = self.db.execute_query_ntb_params(sql_m, (fecha_ini, fecha_fin))
        if rows:
            df_m = pd.DataFrame(rows, columns=cols)
            for _, r in df_m.iterrows():
                did, val = r['DISTRIBUIDOR_ID'], int(r['NUM_MODULOS_NUEVOS_PROPIEDAD'] or 0)
                df.loc[df['DistribuidorId']==did,'NumModulosNuevosPropiedad'] = val

        pers_mov = PersMovtoRenta(self.db)
        df_movtos, _ = pers_mov.recuperar_movtos_pagados_por_periodo(fecha_ini, fecha_fin)
        if df_movtos is None or df_movtos.empty:
            df_movtos = pd.DataFrame()
        else:
            df_movtos = _normalize_cols_upper(df_movtos)

        usuario_nuevo_cache = {}
        candado_nuevo_cache = {}
        modulos_renta_cache = {}
        modulos_renta_pp_cache = {}

        def _es_usuario_nuevo_cached(uid):
            if uid not in usuario_nuevo_cache:
                usuario_nuevo_cache[uid] = self.es_usuario_nuevo(uid, df_movtos, fecha_ini)
            return usuario_nuevo_cache[uid]

        def _es_candado_nuevo_cached(cid, did):
            key = (cid, did)
            if key not in candado_nuevo_cache:
                candado_nuevo_cache[key] = self.es_candado_nuevo(cid, did)
            return candado_nuevo_cache[key]

        def _mod_renta_cached(movto_id):
            if movto_id not in modulos_renta_cache:
                modulos_renta_cache[movto_id] = self.recuperar_num_modulos_nuevos_renta(movto_id)
            return modulos_renta_cache[movto_id]

        def _mod_renta_pp_cached(cid, fcrea, did, movto_id):
            key = (cid, pd.to_datetime(fcrea), did, movto_id)
            if key not in modulos_renta_pp_cache:
                modulos_renta_pp_cache[key] = self.recuperar_num_modulos_nuevos_renta_primer_pago(cid, fcrea, did, movto_id)
            return modulos_renta_pp_cache[key]

        usuarios_renta_set = set()

        if not df_movtos.empty:
            for _, dr in df_movtos.iterrows():
                did = dr['DISTRIBUIDOR_ID']
                if dr['ES_PRIMER_PAGO'] == 'SI':
                    uid = dr['USUARIO_ID']
                    if uid not in usuarios_renta_set and _es_usuario_nuevo_cached(uid):
                        usuarios_renta_set.add(uid)
                    if dr['USO'] == 'r':
                        if _es_candado_nuevo_cached(dr['CANDADO_ID'], did):
                            df.loc[df['DistribuidorId']==did,'NumCandadosNuevosRenta'] += 1
                        df.loc[df['DistribuidorId']==did,'NumModulosNuevosRenta'] += _mod_renta_pp_cached(
                            dr['CANDADO_ID'], dr['FECHA_HORA_CREACION'], did, dr['MOVTO_ID']
                        )
                else:
                    if dr['USO'] == 'r':
                        df.loc[df['DistribuidorId']==did,'NumModulosNuevosRenta'] += _mod_renta_cached(dr['MOVTO_ID'])

            for uid in usuarios_renta_set:
                dids = df_movtos.loc[
                    (df_movtos['USUARIO_ID']==uid) & (df_movtos['USO']=='r'),
                    'DISTRIBUIDOR_ID'
                ].dropna().unique()
                for did in dids:
                    df.loc[df['DistribuidorId']==did,'NumUsuariosNuevosRenta'] += 1

        det_prop = self.get_detalle_clientes_nuevos_propiedad(
            fecha_ini, fecha_fin, val_modulo_stage, modulos_stage
        )
        df['NumModulosNuevosPropiedad'] = df['DistribuidorId'].map(
            det_prop.groupby('DISTRIBUIDOR_ID')['NumModulosContratados'].sum()
        ).fillna(0).astype(int)

        det_rent = self.get_detalle_clientes_nuevos_renta(
            fecha_ini, fecha_fin, val_modulo_stage, modulos_stage
        )
        df['NumModulosNuevosRenta'] = df['DistribuidorId'].map(
            det_rent.groupby('DISTRIBUIDOR_ID')['NumModulosContratados'].sum()
        ).fillna(0).astype(int)

        df['Total clientes nuevos'] = df['NumUsuariosNuevosPropiedad'] + df['NumUsuariosNuevosRenta']
        df['Total candados nuevos'] = df['NumCandadosNuevosPropiedad'] + df['NumCandadosNuevosRenta']
        df['Total módulos nuevos'] = df['NumModulosNuevosPropiedad'] + df['NumModulosNuevosRenta']

        if recuperar_regional:
            info = df.set_index('DistribuidorId')[['DistribuidorPadreId','Partner','RegionalMatriz','Tipo']].to_dict(orient='index')

            def _resolver_zona_like_sql(did):
                current = did
                ultimo_nombre = ''
                visitados = set()
                # recorre hacia el padre mientras cumpla la condición (misma que el SQL)
                while current and current in info and current not in visitados:
                    visitados.add(current)
                    nodo = info[current]
                    nombre = nodo.get('Partner')
                    if nombre:
                        ultimo_nombre = nombre
                        reg = nodo.get('RegionalMatriz')
                        tipo = nodo.get('Tipo')
                    if (reg in ('N', None)) and (tipo not in ('R',)):
                        current = nodo.get('DistribuidorPadreId')
                    else:
                        break

                zona = (ultimo_nombre or '').strip(' "\'(),')
                partner = info.get(did, {}).get('Partner') or ''
                if zona == partner.strip(' "\'(),') or zona == '' or zona.lower() == 'pendiente':
                    zona = 'Sin regional asignada'
                return zona

            df['Zona'] = df['DistribuidorId'].map(_resolver_zona_like_sql).astype(str)
        else:
            df['Zona'] = 'Sin regional asignada'

    # Limpieza de campos finales del dataframe
        df['Zona'] = (
        df['Zona']
        .astype(str)
        .str.strip(' "\'(),')
        .str.replace(r'\s+', ' ', regex=True)
    )
        
        df_final = df[[
            'DistribuidorId','Partner','Zona',
            'NumUsuariosNuevosPropiedad','NumUsuariosNuevosRenta',
            'Total clientes nuevos','Total candados nuevos',
            'NumModulosNuevosPropiedad','NumModulosNuevosRenta','Total módulos nuevos'
        ]].rename(columns={
            'DistribuidorId':'ID del Partner',
            'NumUsuariosNuevosPropiedad':'Clientes nuevos tradicional',
            'NumUsuariosNuevosRenta':'Clientes nuevos suscripción',
            'NumModulosNuevosPropiedad':'Módulos nuevos tradicional',
            'NumModulosNuevosRenta':'Módulos nuevos suscripción'
        })
        
        cols_to_clean = ['Partner', 'Zona']
        for col in cols_to_clean:
            if col in df_final.columns:
                df_final[col] = df_final[col].apply(limpiar_campo)

        return df_final
    


# ---------------------------------------------------------------------------
# CLIENTES NUEVOS
# ---------------------------------------------------------------------------

# Sufijos de razón social, como patrones completos. Tomado de la limpieza de
# `ntb_suscripciones - tableros.ipynb`, que es más segura que eliminar "DE" suelto:
# la versión anterior convertía "DE LA ROSA" en "LA ROSA".
_SUFIJOS_RAZON_SOCIAL = [
    r"\s+S\s*A\s+DE\s+C\s*V\b",
    r"\s+S\s+DE\s+RL\s+DE\s+CV\b",
    r"\s+SA\s+DE\s+CV\b",
    r"\s+S\s*DE\s+CRL\s+DE\s+CV\b",
    r"\s+SAS\s+DE\s+CV\b",
    r"\s+SA\b$",
    r"\s+SAS\b$",
    r"\s+SC\b$",
    r"\s+S\s+C\b$",
    r"\s+S\s+A\b$",
    r"(\b[A-Z]\b\s*&\s*)+\b[A-Z]\b",
]


# ATENCIÓN: función compartida. La usan Clientes Nuevos de Módulos y Clientes Nuevos
# de Servicios Complementarios (filtro de re-registros por razón social). Un cambio
# aquí altera el resultado de ambos reportes; valida los dos antes de modificarla.
def normaliza_nombre(nombre) -> str:
    """Normaliza una razón social para poder compararla entre registros.

    Quita acentos y puntuación, convierte ``&`` en ``Y``, y elimina los sufijos
    de razón social como patrones completos, sin tocar las preposiciones internas
    del nombre.

    Args:
        nombre: Valor de entrada. Si es ``NaN`` devuelve cadena vacía.

    Returns:
        str: Nombre normalizado en mayúsculas.
    """
    if pd.isna(nombre):
        return ""
    s = "".join(ch for ch in unicodedata.normalize("NFKD", str(nombre))
                if not unicodedata.combining(ch)).upper()
    for ch in '.,;:()"\'':
        s = s.replace(ch, '')
    for ch in '-_/':
        s = s.replace(ch, ' ')
    s = s.replace('&', ' Y ')
    for pat in _SUFIJOS_RAZON_SOCIAL:
        s = re.sub(pat, '', s)
    s = re.sub(r'[^A-Z0-9\s]', ' ', s)
    return re.sub(r'\s+', ' ', s).strip()


def _orden_tokens(s: str) -> str:
    """Ordena las palabras alfabéticamente, para neutralizar el orden."""
    return " ".join(sorted(str(s).split())) if s else ""


def similitud_nombres(a: str, b: str) -> float:
    """Similitud 0-100 entre dos nombres ya normalizados.

    Toma el máximo de cinco comparaciones: directa, con las palabras ordenadas, y
    tres sobre la intersección de palabras. Así reconoce nombres invertidos
    (``SAENZ SOTO ENRIQUE`` contra ``ENRIQUE SAENZ SOTO``) y nombres cortos
    contenidos en uno largo.

    Es **informativa**: no decide exclusiones, solo califica los pares que ya
    detectó la raíz del RFC. Deliberadamente no lleva el piso de 90 por dos
    palabras en común que usa el notebook de tableros, porque ahí cualquier par
    que comparta dos palabras sube a 90 aunque sean clientes distintos.

    Args:
        a: Primer nombre, ya pasado por :func:`normaliza_nombre`.
        b: Segundo nombre, ya normalizado.

    Returns:
        float: Similitud entre 0 y 100, con un decimal.
    """
    if not a or not b:
        return 0.0
    if a == b:
        return 100.0
    if a in b or b in a:
        return 96.0
    at, bt = set(a.split()), set(b.split())
    inter = " ".join(sorted(at & bt))
    comb_a, comb_b = " ".join(sorted(at)), " ".join(sorted(bt))
    puntajes = [
        SequenceMatcher(None, a, b).ratio() * 100,
        SequenceMatcher(None, _orden_tokens(a), _orden_tokens(b)).ratio() * 100,
        SequenceMatcher(None, inter, comb_a).ratio() * 100 if inter else 0,
        SequenceMatcher(None, inter, comb_b).ratio() * 100 if inter else 0,
        SequenceMatcher(None, comb_a, comb_b).ratio() * 100,
    ]
    return round(max(puntajes), 1)


RFC_FORMATO = re.compile(r'^[A-ZÑ&]{3,4}[0-9]{6}[A-Z0-9]{3}$')
RFC_GENERICO = re.compile(r'^(XAXX|XEXX|AAXX|XXXX)')


def rfc_raiz(rfc):
    """Raíz del RFC: iniciales + fecha, sin la homoclave completa.

    Devuelve ``None`` cuando el RFC no sirve para identificar: vacío, con el
    formato equivocado, o genérico (``XAXX...``, ``XEXX...``), que se reparte
    entre miles de registros sin relación entre sí. ``'Sin RFC registrado'``,
    el relleno que pone :func:`transform_clientes`, también cae aquí.

    Args:
        rfc: Valor del campo RFC, tal como viene del stage de clientes.

    Returns:
        str | None: Los primeros 10 caracteres del RFC limpio, o ``None``.
    """
    if pd.isna(rfc):
        return None
    x = re.sub(r'[^A-ZÑ&0-9]', '', str(rfc).upper())
    if not RFC_FORMATO.match(x) or RFC_GENERICO.match(x):
        return None
    return x[:10]


def dist_homoclave(rfc_a, rfc_b) -> int:
    """Cuántos caracteres difieren en la parte del RFC que sigue a la raíz.

    La raíz de una persona física es determinista: iniciales del nombre más la
    fecha de nacimiento. Dos personas distintas con las mismas iniciales y la
    misma fecha colisionan por diseño — ``López Mejía Alma`` y ``Loera Montoya
    Alma``, ambas nacidas el 14/04/1974, dan las dos ``LOMA740414``. La homoclave
    es justamente lo que el SAT asigna para separarlas.

    De ahí la lectura:

    * diferencia de **un** carácter -> el mismo RFC capturado con un error
    * diferencia de **dos o más**   -> dos RFC realmente distintos

    Args:
        rfc_a: RFC del candidato, tal como viene del padrón.
        rfc_b: RFC del registro con el que empata la raíz.

    Returns:
        int: Número de caracteres distintos. Devuelve ``0`` cuando alguno de los
            dos no alcanza a tener homoclave, para no descartar por falta de dato.
    """
    x = re.sub(r'[^A-ZÑ&0-9]', '', str(rfc_a).upper())
    y = re.sub(r'[^A-ZÑ&0-9]', '', str(rfc_b).upper())
    if len(x) < 11 or len(y) < 11:
        return 0
    hx, hy = x[10:], y[10:]
    n = min(len(hx), len(hy))
    return sum(1 for i in range(n) if hx[i] != hy[i]) + abs(len(hx) - len(hy))


def _filtrar_renta_por_novedad(
    df_renta_raw: pd.DataFrame,
    suscripciones_stage: pd.DataFrame,
    movtos_renta_stage: pd.DataFrame,
    fecha_ini,
) -> pd.DataFrame:
    """Descarta usuarios de renta que tienen renovaciones previas al periodo.

    NOTA: con el ancla por ``USUARIO_ID`` de
    :func:`extracts.extract_clientes_nuevos_renta` este filtro quedó
    prácticamente redundante — un cobro pagado previo es una condición más
    fuerte que una ``'Renovación'`` previa. Se conserva como red de seguridad.

    Su límite conocido, y la razón por la que no bastaba: solo mira movimientos
    ``'Renovación'`` (``TIPO='R'``), ignorando ``'Activación'`` y
    ``'Reactivación'`` anteriores. Un cliente anual que activó en junio y no ha
    renovado todavía pasaba este filtro sin problema.

    Versión vectorizada de la lógica ``es_usuario_nuevo`` del notebook.
    Un usuario se considera existente si alguna de sus suscripciones de tipo
    ``'Módulos'`` tiene un movimiento ``'Renovación'`` con ``FECHA_COBRO``
    anterior a ``fecha_ini``.

    Args:
        df_renta_raw (pd.DataFrame): Salida de
            :func:`~extracts.extract_clientes_nuevos_renta`.
        suscripciones_stage (pd.DataFrame): Stage de suscripciones con columnas
            ``SUSCRIPCION_ID``, ``USUARIO_ID``, ``TIPO_SUSCRIPCION``.
        movtos_renta_stage (pd.DataFrame): Stage de movimientos de renta con
            columnas ``SUSCRIPCION_ID``, ``TIPO_MOVIMIENTO``, ``FECHA_COBRO``.
        fecha_ini: Fecha de inicio del periodo. Los movimientos anteriores a
            esta fecha se consideran historial previo.

    Returns:
        pd.DataFrame: Subconjunto de ``df_renta_raw`` con usuarios verdaderamente
            nuevos en suscripción.
    """
    if df_renta_raw.empty:
        return df_renta_raw.copy()

    suscs_modulos = suscripciones_stage[
        suscripciones_stage['TIPO_SUSCRIPCION'].astype(str) == 'Módulos'
    ][['SUSCRIPCION_ID', 'USUARIO_ID']].drop_duplicates()

    fecha_ini_dt = pd.to_datetime(fecha_ini)
    fechas_cobro = pd.to_datetime(movtos_renta_stage['FECHA_COBRO'], errors='coerce')

    renovaciones_previas = movtos_renta_stage.loc[
        (movtos_renta_stage['TIPO_MOVIMIENTO'].astype(str) == 'Renovación') &
        (fechas_cobro < fecha_ini_dt),
        ['SUSCRIPCION_ID']
    ].drop_duplicates()

    suscs_con_historial = suscs_modulos.merge(renovaciones_previas, on='SUSCRIPCION_ID', how='inner')
    usuarios_existentes = set(suscs_con_historial['USUARIO_ID'].unique())

    return df_renta_raw[~df_renta_raw['USUARIO_ID'].isin(usuarios_existentes)].copy()


def _clasificar_modalidades(
    df_venta_raw: pd.DataFrame,
    df_renta_raw: pd.DataFrame,
) -> pd.DataFrame:
    """Unifica los datasets de venta y renta y asigna la modalidad a cada usuario.

    Los usuarios que aparecen en ambos datasets reciben modalidad ``'Mixto'``.
    Los de solo venta reciben ``'Tradicional'`` y los de solo renta ``'Suscripción'``.
    Para usuarios ``'Mixto'`` se usa la fecha de la venta (``FECHA_PROG``).

    Args:
        df_venta_raw (pd.DataFrame): Salida de
            :func:`~extracts.extract_clientes_nuevos_venta`.
        df_renta_raw (pd.DataFrame): Salida filtrada de
            :func:`_filtrar_renta_por_novedad`.

    Returns:
        pd.DataFrame: DataFrame con columnas ``USUARIO_ID``, ``DISTRIBUIDOR_ID``,
            ``FECHA``, ``MODALIDAD``. Una fila por usuario.
    """
    ids_venta = set(df_venta_raw['USUARIO_ID'].unique()) if not df_venta_raw.empty else set()
    ids_renta = set(df_renta_raw['USUARIO_ID'].unique()) if not df_renta_raw.empty else set()
    mixtos = ids_venta & ids_renta

    dfs = []

    if not df_venta_raw.empty:
        # CORRECCIÓN: orden explícito antes de deduplicar. Sin él, el
        # drop_duplicates conservaba la fila que Firebird devolviera primero,
        # y la fecha asignada era indeterminista entre corridas.
        venta = (
            df_venta_raw
            .sort_values(['USUARIO_ID', 'FECHA_PROG'], kind='mergesort')
            .drop_duplicates('USUARIO_ID', keep='first')
            .copy()
        )
        venta = venta.rename(columns={'FECHA_PROG': 'FECHA'})
        venta['MODALIDAD'] = venta['USUARIO_ID'].map(
            lambda uid: 'Mixto' if uid in mixtos else 'Tradicional'
        )
        dfs.append(venta[['USUARIO_ID', 'DISTRIBUIDOR_ID', 'FECHA', 'MODALIDAD']])

    if not df_renta_raw.empty:
        # CORRECCIÓN: mismo orden explícito. Con el ancla por USUARIO_ID de
        # extract_clientes_nuevos_renta ya llega una sola fila por usuario,
        # así que esto es red de seguridad, no la defensa principal.
        renta = (
            df_renta_raw[~df_renta_raw['USUARIO_ID'].isin(ids_venta)]
            .sort_values(['USUARIO_ID', 'FECHA_COBRO'], kind='mergesort')
            .drop_duplicates('USUARIO_ID', keep='first')
            .copy()
        )
        renta = renta.rename(columns={'FECHA_COBRO': 'FECHA'})
        renta['MODALIDAD'] = 'Suscripción'
        dfs.append(renta[['USUARIO_ID', 'DISTRIBUIDOR_ID', 'FECHA', 'MODALIDAD']])

    if not dfs:
        return pd.DataFrame(columns=['USUARIO_ID', 'DISTRIBUIDOR_ID', 'FECHA', 'MODALIDAD'])

    return pd.concat(dfs, ignore_index=True)


# ATENCIÓN: función compartida. La usan Clientes Nuevos de Módulos y Clientes Nuevos
# de Servicios Complementarios. Servicios pasa en ``modulos_renta_stage`` un DataFrame
# con solo ``USUARIO_ID`` (clientes con algún pago de servicios) y ``None`` en
# ``valor_mod_stage``: de esos dos parámetros solo se usa la columna ``USUARIO_ID`` como
# conjunto de cuentas "con actividad". Si cambias esa forma de uso, o las columnas de
# salida (existe_en_hist, motivo_existe, usuario_id_previo, otros_mismo_nombre,
# similitud_nombre), valida también el reporte de Servicios.
def _buscar_historial_nombre(
    df_candidatos: pd.DataFrame,
    clientes_stage: pd.DataFrame,
    valor_mod_stage: pd.DataFrame = None,
    modulos_renta_stage: pd.DataFrame = None,
) -> pd.DataFrame:
    """Detecta candidatos que ya existían en el padrón con otro ``USUARIO_ID``.

    Combina dos señales:

    1. **Razón social normalizada repetida** (el criterio original). Si el nombre
       normalizado aparece dos o más veces en ``clientes_stage``, se marca.
    2. **Raíz de RFC compartida** con exactamente un registro más, y que ese otro
       registro muestre actividad. Es la señal que agarra los re-registros reales,
       donde el nombre cambió tanto que la comparación textual no los une.

    Args:
        df_candidatos (pd.DataFrame): DataFrame con al menos ``USUARIO_ID``.
        clientes_stage (pd.DataFrame): Stage de clientes con ``USUARIO_ID``,
            ``CLIENTE`` y, si está disponible, ``RFC``.
        valor_mod_stage (pd.DataFrame): Stage de valor de módulo. Se usa solo
            para comprobar que el registro pareado tiene actividad real.
        modulos_renta_stage (pd.DataFrame): Stage de módulos de suscripción,
            con el mismo propósito.

    Returns:
        pd.DataFrame: ``df_candidatos`` con ``existe_en_hist`` (bool),
            ``motivo_existe`` (str), ``usuario_id_previo`` y ``similitud_nombre``.
    """
    df = df_candidatos.copy()
    hist = clientes_stage.drop_duplicates('USUARIO_ID').copy()

    # ---------- Señal 1: razón social normalizada repetida (criterio original) ----------
    hist['_k_nom'] = hist['CLIENTE'].map(normaliza_nombre)
    conteo_nom = hist[hist['_k_nom'] != ''].groupby('_k_nom').size()

    nombre_map = hist.set_index('USUARIO_ID')['CLIENTE'].to_dict()
    df['_nombre'] = df['USUARIO_ID'].map(nombre_map)
    df['_k_nom'] = df['_nombre'].map(normaliza_nombre)
    df['_por_nombre'] = df['_k_nom'].map(conteo_nom).fillna(0).astype(int) >= 2

    # Con quién empata el nombre. La señal por sí sola solo cuenta repeticiones;
    # sin esto el reporte dice "ya existía" sin decir como quién, que es justo lo
    # que hace falta para revisar la exclusión a mano.
    df['_previo_nom'] = pd.NA
    df['_otros_mismo_nombre'] = ''
    claves = set(df.loc[df['_por_nombre'], '_k_nom'])
    if claves:
        grupos = hist[hist['_k_nom'].isin(claves)].groupby('_k_nom')['USUARIO_ID'].apply(list)
        unico, todos = {}, {}
        for clave, ids in grupos.items():
            for uid in ids:
                otros = [i for i in ids if i != uid]
                todos[uid] = ", ".join(str(i) for i in sorted(otros))
                # Solo se nombra un previo cuando no hay ambigüedad. Un grupo de
                # tres o más suele ser una organización con sucursales, no un
                # re-registro, y elegir uno sería inventar una relación.
                if len(otros) == 1:
                    unico[uid] = otros[0]
        df['_previo_nom'] = df['USUARIO_ID'].map(unico)
        df['_otros_mismo_nombre'] = df['USUARIO_ID'].map(todos).fillna('')

    # ---------- Señal 2: raíz de RFC compartida con UN solo registro anterior ----------
    # El RFC se captura con errores en la homoclave, así que dos registros del mismo
    # cliente rara vez comparten el RFC completo pero sí su raíz (iniciales + fecha).
    #
    # La cardinalidad del grupo es lo que separa los dos fenómenos:
    #   grupo de 2       -> el mismo cliente dado de alta dos veces
    #   grupo de 3 o más -> una organización con sucursales o delegaciones, que
    #                       comparten raíz de RFC pero son clientes distintos
    #                       (p. ej. las 8 delegaciones de Cruz Roja Mexicana).
    if 'RFC' in hist.columns:
        hist['_k_rfc'] = hist['RFC'].map(rfc_raiz)
        con_rfc = hist[hist['_k_rfc'].notna()]
        tam_grupo = con_rfc.groupby('_k_rfc')['USUARIO_ID'].transform('size')
        pares = con_rfc[tam_grupo == 2]

        # Cada registro del par apunta al otro: da igual cuál ID se creó primero,
        # porque la historia del cliente puede estar repartida entre los dos.
        #
        # Compartir la raíz del RFC no basta: el otro registro tiene que demostrar
        # que el cliente ya existía. Sin esta condición se excluyen altas duplicadas
        # que nunca se usaron, y el cliente no se cuenta en ningún mes.
        con_actividad = set()
        if valor_mod_stage is not None and not valor_mod_stage.empty:
            con_actividad |= set(valor_mod_stage['USUARIO_ID'].unique())
        if modulos_renta_stage is not None and not modulos_renta_stage.empty:
            con_actividad |= set(modulos_renta_stage['USUARIO_ID'].dropna().unique())

        previo = {}
        for _, grupo in pares.groupby('_k_rfc')['USUARIO_ID']:
            a, b = sorted(grupo.tolist())
            if b in con_actividad:
                previo[a] = b
            if a in con_actividad:
                previo[b] = a

        # Compartir la raíz no basta cuando la homoclave dice que son dos RFC
        # distintos: ahí la colisión es la esperada entre dos contribuyentes con
        # las mismas iniciales y la misma fecha, y hace falta que el nombre lo
        # respalde. Ver :func:`dist_homoclave`.
        rfc_de = hist.set_index('USUARIO_ID')['RFC'].to_dict()
        descartados_por_homoclave = set()
        for uid, par in previo.items():
            if dist_homoclave(rfc_de.get(uid), rfc_de.get(par)) < 2:
                continue
            sim = similitud_nombres(normaliza_nombre(nombre_map.get(uid, '')),
                                    normaliza_nombre(nombre_map.get(par, '')))
            if sim < 90:
                descartados_por_homoclave.add(uid)
        for uid in descartados_por_homoclave:
            previo.pop(uid, None)

        df['_previo_rfc'] = df['USUARIO_ID'].map(previo)
        df['_por_rfc'] = df['_previo_rfc'].notna()
    else:
        df['_previo_rfc'] = pd.NA
        df['_por_rfc'] = False

    # ---------- Resultado ----------
    df['existe_en_hist'] = df['_por_nombre'] | df['_por_rfc']
    df['motivo_existe'] = np.select(
        [df['_por_nombre'] & df['_por_rfc'], df['_por_nombre'], df['_por_rfc']],
        ['razón social y RFC', 'razón social repetida', 'raíz de RFC compartida'],
        default='',
    )
    # El previo sale del RFC cuando esa señal disparó; si no, del nombre. Llenarlo
    # no cambia a quién se excluye: 'existe_en_hist' ya quedó decidido arriba.
    # Se pasa a object antes de rellenar. Si ningún candidato coincidió por RFC la
    # columna queda float64 (puros NaN), y si tampoco hubo nombres repetidos
    # '_previo_nom' es pd.NA (object); pandas rechaza meter pd.NA en float64 y la
    # corrida truena (pasa con pocos candidatos: un mes de Servicios, o Módulos
    # filtrado por un distribuidor chico). Es columna de auditoría: no cambia a
    # quién se excluye ni llega al reporte de Módulos.
    df['usuario_id_previo'] = df['_previo_rfc'].astype(object)
    faltan = df['usuario_id_previo'].isna()
    df.loc[faltan, 'usuario_id_previo'] = df.loc[faltan, '_previo_nom']
    df['otros_mismo_nombre'] = df['_otros_mismo_nombre']

    # Score informativo del par detectado por RFC. Solo se calcula sobre esos
    # pares (una decena por corrida), no contra el padrón completo: cruzar todos
    # contra todos serían 61 millones de comparaciones y casi dos horas.
    df['similitud_nombre'] = [
        similitud_nombres(normaliza_nombre(nombre_map.get(u, '')),
                          normaliza_nombre(nombre_map.get(p, '')))
        if pd.notna(p) else pd.NA
        for u, p in zip(df['USUARIO_ID'], df['usuario_id_previo'])
    ]

    return df.drop(columns=['_nombre', '_k_nom', '_por_nombre', '_previo_rfc', '_por_rfc',
                            '_previo_nom', '_otros_mismo_nombre'])


def _calcular_licenciamiento(
    df_candidatos: pd.DataFrame,
    valor_mod_stage: pd.DataFrame,
    modulos_renta_stage: pd.DataFrame,
) -> pd.DataFrame:
    """Añade columnas de licenciamiento tradicional y de suscripción al DataFrame.

    Usa ``valor_mod_stage`` para el licenciamiento tradicional y
    ``modulos_renta_stage`` (movimiento más reciente por suscripción) para
    el licenciamiento de renta.

    Args:
        df_candidatos (pd.DataFrame): Candidatos con al menos ``USUARIO_ID``.
        valor_mod_stage (pd.DataFrame): Stage de valor de módulo con columnas
            ``USUARIO_ID``, ``CANDADO_ID``, ``USO_CANDADO``, ``SISTEMA_ID``,
            ``NUMUSUARIOS``.
        modulos_renta_stage (pd.DataFrame): Stage de módulos de suscripción con
            columnas ``USUARIO_ID``, ``SUSCRIPCION_ID``, ``MOVTO_RENTA_ID``,
            ``MODULO``, ``NUM_USUARIOS``.

    Returns:
        pd.DataFrame: ``df_candidatos`` enriquecido con las columnas:
            ``Num_usuarios_trad``, ``Cantidad_modulos_trad``, ``Candados``
            (tradicional) y ``Num_usuarios_renta``, ``Cantidad_modulos_renta``,
            ``Suscripciones``, ``LISTA_MODULOS_R``, ``LISTA_MODULOS_T`` (renta).
    """
    df = df_candidatos.copy()
    usuario_ids = set(df['USUARIO_ID'].unique())

    # --- Tradicional ---
    df_trad = valor_mod_stage[
        (valor_mod_stage['USUARIO_ID'].isin(usuario_ids)) &
        (valor_mod_stage['USO_CANDADO'].astype(str) == 'Tradicional')
    ].copy()

    resumen_trad = (
        df_trad
        .groupby('USUARIO_ID')
        .agg(
            Num_usuarios_trad=('NUMUSUARIOS', 'sum'),
            Cantidad_modulos_trad=('SISTEMA_ID', 'nunique'),
            Candados=('CANDADO_ID', 'nunique'),
        )
        .reset_index()
    )

    # --- Suscripción (movimiento más reciente por suscripción) ---
    df_renta_mods = modulos_renta_stage[
        modulos_renta_stage['USUARIO_ID'].isin(usuario_ids)
    ].copy()

    if not df_renta_mods.empty and 'MOVTO_RENTA_ID' in df_renta_mods.columns:
        movto_max = (
            df_renta_mods
            .groupby(['SUSCRIPCION_ID', 'USUARIO_ID'])['MOVTO_RENTA_ID']
            .max()
            .reset_index()
        )
        df_renta_reciente = df_renta_mods[
            df_renta_mods['MOVTO_RENTA_ID'].isin(movto_max['MOVTO_RENTA_ID'])
        ]
    else:
        df_renta_reciente = df_renta_mods

    resumen_renta = (
        df_renta_reciente
        .groupby('USUARIO_ID')
        .agg(
            Num_usuarios_renta=('NUM_USUARIOS', 'sum'),
            Cantidad_modulos_renta=('MODULO', 'count'),
            Suscripciones=('SUSCRIPCION_ID', 'nunique'),
        )
        .reset_index()
    )

    df = df.merge(resumen_trad, on='USUARIO_ID', how='left')
    df = df.merge(resumen_renta, on='USUARIO_ID', how='left')

    cols_num = [
        'Num_usuarios_trad', 'Cantidad_modulos_trad', 'Candados',
        'Num_usuarios_renta', 'Cantidad_modulos_renta', 'Suscripciones',
    ]
    df[cols_num] = df[cols_num].fillna(0).astype('int64')

    # Listas de módulos para análisis
    if not df_renta_reciente.empty:
        lista_r = (
            df_renta_reciente
            .groupby('USUARIO_ID')['MODULO']
            .apply(lambda x: ' '.join(x.dropna().astype(str).unique()))
            .reset_index()
            .rename(columns={'MODULO': 'LISTA_MODULOS_R'})
        )
        df = df.merge(lista_r, on='USUARIO_ID', how='left')
    else:
        df['LISTA_MODULOS_R'] = ''

    if not df_trad.empty:
        lista_t = (
            df_trad
            .groupby('USUARIO_ID')['MODULO']
            .apply(lambda x: ' '.join(x.dropna().astype(str).unique()))
            .reset_index()
            .rename(columns={'MODULO': 'LISTA_MODULOS_T'})
        )
        df = df.merge(lista_t, on='USUARIO_ID', how='left')
    else:
        df['LISTA_MODULOS_T'] = ''

    df['LISTA_MODULOS_R'] = df['LISTA_MODULOS_R'].fillna('')
    df['LISTA_MODULOS_T'] = df['LISTA_MODULOS_T'].fillna('')

    return df


def _clasificar_tipo_cliente(df: pd.DataFrame) -> pd.DataFrame:
    """Aplica la máscara de negocio para clasificar clientes como Nuevo o Existente.

    Un cliente es **Nuevo** si:

    * No tiene historial de nombre previo (``existe_en_hist = False``).
    * **Y** cumple con el perfil de licenciamiento esperado para su modalidad:

      - ``'Suscripción'``: no tiene candados tradicionales (``Candados == 0``)
        y sí tiene suscripciones (``Suscripciones != 0``).
      - ``'Tradicional'``: tiene al menos un candado (``Candados != 0``)
        y no tiene suscripciones (``Suscripciones == 0``).

    Los usuarios ``'Mixto'`` son considerados Existentes por tener historial
    en ambas modalidades simultáneamente.

    Args:
        df (pd.DataFrame): DataFrame con columnas ``existe_en_hist``,
            ``MODALIDAD``, ``Candados``, ``Suscripciones``.

    Returns:
        pd.DataFrame: Mismo DataFrame con la columna ``Tipo_Cliente`` añadida
            (``'Nuevo'`` | ``'Existente'``).
    """
    df = df.copy()

    mask_nuevo = (
        (~df['existe_en_hist']) &
        (
            (
                (df['MODALIDAD'] == 'Suscripción') &
                (df['Candados'] == 0) &
                (df['Suscripciones'] != 0)
            )
            |
            (
                (df['MODALIDAD'] == 'Tradicional') &
                (df['Candados'] != 0) &
                (df['Suscripciones'] == 0)
            )
        )
    )

    df['Tipo_Cliente'] = np.where(mask_nuevo, 'Nuevo', 'Existente')
    return df


# ATENCIÓN: función compartida. La usan Clientes Nuevos de Módulos y Clientes Nuevos
# de Servicios Complementarios (cliente, ramo, giro, ciudad, partner y regional).
# Un cambio en sus columnas de entrada o salida altera ambos reportes; valida los dos.
def _enriquecer_info_cliente(
    df_nuevos: pd.DataFrame,
    clientes_stage: pd.DataFrame,
    partners_stage: pd.DataFrame,
) -> pd.DataFrame:
    """Añade datos demográficos del cliente y del partner desde los stages existentes.

    Realiza un ``LEFT JOIN`` por ``USUARIO_ID`` con ``clientes_stage`` para obtener
    nombre, giro, email, teléfono y ciudad; y un ``LEFT JOIN`` por ``DISTRIBUIDOR_ID``
    con ``partners_stage`` para obtener el nombre del partner y la zona/regional.

    Args:
        df_nuevos (pd.DataFrame): Clientes clasificados como Nuevo con al menos
            ``USUARIO_ID`` y ``DISTRIBUIDOR_ID``.
        clientes_stage (pd.DataFrame): Stage de clientes con columnas de datos
            demográficos.
        partners_stage (pd.DataFrame): Stage de distribuidores con columnas
            ``DISTRIBUIDOR_ID``, ``PARTNER``, ``REGIONAL``.

    Returns:
        pd.DataFrame: ``df_nuevos`` con las columnas demográficas añadidas.
    """
    cols_cliente = [
        'USUARIO_ID', 'CLIENTE','RFC','RAMO', 'GIRO', 'CIUDAD',
    ]
    available = [c for c in cols_cliente if c in clientes_stage.columns]
    df = df_nuevos.merge(
        clientes_stage[available].drop_duplicates('USUARIO_ID'),
        on='USUARIO_ID',
        how='left',
    )

    cols_partner = ['DISTRIBUIDOR_ID', 'PARTNER', 'REGIONAL']
    available_p = [c for c in cols_partner if c in partners_stage.columns]
    df = df.merge(
        partners_stage[available_p],
        on='DISTRIBUIDOR_ID',
        how='left',
    )

    return df


def _calcular_valor_cliente(
    df_nuevos: pd.DataFrame,
    valor_mod_stage: pd.DataFrame,
    modulos_renta_stage: pd.DataFrame,
) -> pd.DataFrame:
    """Calcula el valor económico de cada cliente nuevo usando datos de los stages.

    El valor total es la suma de:

    * **Tradicional**: ``ValorModulo`` de ``valor_mod_stage`` filtrado por
      ``USO_CANDADO == 'Tradicional'``.
    * **Suscripción**: ``IMPORTE_UNITARIO`` del movimiento de renta más reciente
      por suscripción en ``modulos_renta_stage``.

    Args:
        df_nuevos (pd.DataFrame): Clientes nuevos con al menos ``USUARIO_ID``.
        valor_mod_stage (pd.DataFrame): Stage de valor de módulo.
        modulos_renta_stage (pd.DataFrame): Stage de módulos de suscripción.

    Returns:
        pd.DataFrame: ``df_nuevos`` con la columna ``Valor`` (float) añadida.
    """
    df = df_nuevos.copy()
    usuario_ids = set(df['USUARIO_ID'].unique())

    valor_trad = (
        valor_mod_stage[
            (valor_mod_stage['USUARIO_ID'].isin(usuario_ids)) &
            (valor_mod_stage['USO_CANDADO'].astype(str) == 'Tradicional')
        ]
        .groupby('USUARIO_ID')['VALORMODULO']
        .sum()
        .reset_index()
        .rename(columns={'VALORMODULO': '_v_trad'})
    )

    df_rm = modulos_renta_stage[modulos_renta_stage['USUARIO_ID'].isin(usuario_ids)].copy()

    if not df_rm.empty and 'MOVTO_RENTA_ID' in df_rm.columns and 'IMPORTE_UNITARIO' in df_rm.columns:
        movto_max = (
            df_rm
            .groupby(['SUSCRIPCION_ID', 'USUARIO_ID'])['MOVTO_RENTA_ID']
            .max()
            .reset_index()
        )
        df_rm_reciente = df_rm[df_rm['MOVTO_RENTA_ID'].isin(movto_max['MOVTO_RENTA_ID'])]
        valor_renta = (
            df_rm_reciente
            .groupby('USUARIO_ID')['IMPORTE_UNITARIO']
            .sum()
            .reset_index()
            .rename(columns={'IMPORTE_UNITARIO': '_v_renta'})
        )
    else:
        valor_renta = pd.DataFrame(columns=['USUARIO_ID', '_v_renta'])

    df = df.merge(valor_trad, on='USUARIO_ID', how='left')
    df = df.merge(valor_renta, on='USUARIO_ID', how='left')
    df['_v_trad'] = pd.to_numeric(df['_v_trad'], errors='coerce').fillna(0)
    df['_v_renta'] = pd.to_numeric(df['_v_renta'], errors='coerce').fillna(0)
    df['Valor_licenciamiento'] = (df['_v_trad'] + df['_v_renta']).round(2)
    return df.drop(columns=['_v_trad', '_v_renta'])


def transform_clientes_nuevos(
    df_venta_raw: pd.DataFrame,
    df_renta_raw: pd.DataFrame,
    clientes_stage: pd.DataFrame,
    valor_mod_stage: pd.DataFrame,
    modulos_renta_stage: pd.DataFrame,
    suscripciones_stage: pd.DataFrame,
    movtos_renta_stage: pd.DataFrame,
    partners_stage: pd.DataFrame,
    fecha_ini,
) -> pd.DataFrame:
    """Orquesta la detección y clasificación de clientes exclusivamente nuevos.

    Ejecuta el flujo completo de transformación en 9 pasos:

    1. Validar novedad en renta (descartar usuarios con renovaciones previas).
    2. Unificar venta y renta, asignar modalidad (Tradicional/Suscripción/Mixto).
    3. Buscar historial por nombre normalizado en ``clientes_stage``.
    4. Calcular licenciamiento desde ``valor_mod_stage`` y ``modulos_renta_stage``.
    5. Clasificar cada candidato como Nuevo o Existente.
    6. Filtrar solo los clasificados como Nuevo.
    7. Enriquecer con información demográfica del cliente y del partner.
    8. Calcular valor económico.
    9. Construir el DataFrame de salida con columnas estándar.

    Args:
        df_venta_raw (pd.DataFrame): Salida de
            :func:`~extracts.extract_clientes_nuevos_venta`.
        df_renta_raw (pd.DataFrame): Salida de
            :func:`~extracts.extract_clientes_nuevos_renta`.
        clientes_stage (pd.DataFrame): Stage completo de clientes.
        valor_mod_stage (pd.DataFrame): Stage de valor de módulo.
        modulos_renta_stage (pd.DataFrame): Stage de módulos de suscripción
            (salida de ``transform_mods_suscripciones_msp``).
        suscripciones_stage (pd.DataFrame): Stage de suscripciones.
        movtos_renta_stage (pd.DataFrame): Stage de movimientos de renta.
        partners_stage (pd.DataFrame): Stage de distribuidores/partners.
        fecha_ini: Fecha de inicio del periodo (``date`` o ``str`` ``YYYY-MM-DD``).

    Returns:
        pd.DataFrame: Clientes exclusivamente nuevos con las columnas:
            ``USUARIO_ID``, ``Fecha``, ``CLIENTE``, ``NOMBRE_COMERCIAL``,
            ``GIRO``, ``CONTACTO``, ``EMAIL``, ``TELEFONO``, ``MODALIDAD``,
            ``CIUDAD``, ``PARTNER``, ``REGIONAL``, ``Valor``, ``Modulos``,
            ``Num_usuarios``, ``Num_modulos``, ``Suscripciones_Candados``.
            Devuelve DataFrame vacío si no se detectan clientes nuevos.
    """
    print("Transformando datos de Clientes Nuevos...")

    # 1. Validar novedad en renta
    df_renta_filtrado = _filtrar_renta_por_novedad(
        df_renta_raw, suscripciones_stage, movtos_renta_stage, fecha_ini
    )

    # 2. Unificar y clasificar modalidades
    df_candidatos = _clasificar_modalidades(df_venta_raw, df_renta_filtrado)

    if df_candidatos.empty:
        print('No se encontraron candidatos a clientes nuevos.')
        return pd.DataFrame()

    # 3. Buscar historial por nombre y por raíz de RFC.
    #    Los stages de licenciamiento entran aquí solo como evidencia de que el
    #    registro pareado por RFC tuvo actividad real.
    df_candidatos = _buscar_historial_nombre(
        df_candidatos, clientes_stage, valor_mod_stage, modulos_renta_stage
    )

    # 4. Calcular licenciamiento desde stages
    df_candidatos = _calcular_licenciamiento(
        df_candidatos, valor_mod_stage, modulos_renta_stage
    )

    # 5. Clasificar Nuevo / Existente
    df_candidatos = _clasificar_tipo_cliente(df_candidatos)

    # 6. Filtrar solo nuevos
    df_nuevos = df_candidatos[df_candidatos['Tipo_Cliente'] == 'Nuevo'].copy()

    if df_nuevos.empty:
        print('No se encontraron clientes exclusivamente nuevos en el periodo.')
        return pd.DataFrame()

    # 7. Enriquecer con info de cliente y partner
    df_nuevos = _enriquecer_info_cliente(df_nuevos, clientes_stage, partners_stage)

    # 8. Calcular valor económico
    df_nuevos = _calcular_valor_cliente(df_nuevos, valor_mod_stage, modulos_renta_stage)

    # 9. Construir columnas finales
    df_nuevos['Num_usuarios'] = df_nuevos[['Num_usuarios_renta', 'Num_usuarios_trad']].max(axis=1)
    df_nuevos['Num_modulos'] = df_nuevos[['Cantidad_modulos_renta', 'Cantidad_modulos_trad']].max(axis=1)
    df_nuevos['Suscripciones_Candados'] = df_nuevos[['Candados', 'Suscripciones']].max(axis=1)

    # Renombrar FECHA -> Fecha
    if 'FECHA' in df_nuevos.columns:
        df_nuevos = df_nuevos.rename(columns={'FECHA': 'Fecha'})

    _to_date(df_nuevos, 'Fecha')

    partes_modulos = []
    for col in ['LISTA_MODULOS_R', 'LISTA_MODULOS_T']:
        if col in df_nuevos.columns:
            partes_modulos.append(df_nuevos[col].fillna('').astype(str))

    if partes_modulos:
        df_nuevos['Modulos'] = partes_modulos[0]
        for parte in partes_modulos[1:]:
            df_nuevos['Modulos'] = df_nuevos['Modulos'].str.cat(
                parte.where(parte != '', other=pd.NA), sep=' ', na_rep=''
            )
        df_nuevos['Modulos'] = df_nuevos['Modulos'].str.strip(' ')
    else:
        df_nuevos['Modulos'] = ''

    output_cols = [
        'USUARIO_ID', 'Fecha', 'CLIENTE','RFC','RAMO', 'GIRO',
        'MODALIDAD', 'CIUDAD', 'DISTRIBUIDOR_ID',
        'PARTNER', 'REGIONAL', 'Valor_licenciamiento', 'Modulos',
        'Num_usuarios', 'Num_modulos', 'Suscripciones_Candados',
    ]
    available_out = [c for c in output_cols if c in df_nuevos.columns]
    df_result = df_nuevos[available_out].reset_index(drop=True)

    print(f"Clientes nuevos detectados: {len(df_result)}")
    return df_result


def clientes_nuevos_enriquecido(
    df_clientes_nuevos: pd.DataFrame,
    suscripciones_stage: pd.DataFrame,
    movtos_renta_stage: pd.DataFrame,
    fecha_ini,
    fecha_fin,
) -> pd.DataFrame:
    
    # Solo suscripciones de Módulos: es el ERP, que es lo que define al cliente nuevo.
    # Microsip Go, Microsip Server, SICS, Facturador en Línea e integración bancaria son
    # servicios complementarios y contaminaban tanto la frecuencia como el valor cobrado.
    # Filtrar por lo que sí se quiere, en vez de excluir 'AG', deja de depender de que ese
    # código llegue sin traducir desde el CASE de extract_suscripciones.
    suscr_modulos = (
    suscripciones_stage
    .loc[suscripciones_stage['TIPO_SUSCRIPCION'].eq('Módulos'),
         ['USUARIO_ID', 'SUSCRIPCION_ID', 'CANDADO_ID', 'ESTATUS_SUSCRIPCION', 'FRECUENCIA','TIPO_SUSCRIPCION', 'FECHA_ACTIVACION', 'IMPORTE_SUSCRIPCION']]
    .set_index('SUSCRIPCION_ID')
    )

    suscr_modulos['FRECUENCIA'] = suscr_modulos['FRECUENCIA'].str.strip()

    # ----------------------------- Agregar la frecuencia del cliente -------------------
    usuarios_con_activo = (
        suscr_modulos.groupby('USUARIO_ID')['ESTATUS_SUSCRIPCION']
        .transform(lambda x: (x == 'Activa').any())
    )

    # Filtrar por activas o cualquier otro estatus
    df_filtrado = suscr_modulos[
        (usuarios_con_activo & (suscr_modulos['ESTATUS_SUSCRIPCION'] == 'Activa')) |
        (~usuarios_con_activo)
    ]

    resultado_frecuencia = (
        df_filtrado.groupby('USUARIO_ID')['FRECUENCIA']
        .agg(lambda x: " ".join(sorted(x.unique())))
        .reset_index(name='Frecuencia')
    )

    # Añadir frecuencia del cliente
    df_clientes_nuevos= df_clientes_nuevos.merge(
        resultado_frecuencia,
        on='USUARIO_ID',
        how='left'
    )

    df_clientes_nuevos['Frecuencia'] = df_clientes_nuevos['Frecuencia'].str.strip()
    df_clientes_nuevos['Frecuencia'] = df_clientes_nuevos['Frecuencia'].fillna('Sin frecuencia')

    #-------------------------------------Valor real---------------------------------------
        # Copia base
    movtos = movtos_renta_stage.copy()

    # Asegurar tipos
    movtos['FECHA_COBRO'] = pd.to_datetime(movtos['FECHA_COBRO'], errors='coerce')
    movtos['IMPORTE'] = pd.to_numeric(movtos['IMPORTE'], errors='coerce').fillna(0.0)

    # Cuando el cobro se factura de forma agrupada, la fila del cliente trae FECHA_COBRO
    # vacía y la fecha vive en el movimiento agrupador. Sin resolverla, esos cobros no se
    # suman y el cliente puede quedar en cero. Es el mismo criterio que usa el ancla en
    # extract_clientes_nuevos_renta.
    fecha_del_agrupador = (
        movtos.drop_duplicates('MOVTO_RENTA_ID')
        .set_index('MOVTO_RENTA_ID')['FECHA_COBRO']
    )
    movtos['FECHA_COBRO_EFECTIVA'] = movtos['FECHA_COBRO'].fillna(
        movtos['MOVTO_RENTA_AGRUPADOR_ID'].map(fecha_del_agrupador)
    )

    mask = (
        movtos['ESTATUS_CONCILIACION'].str.lower().eq('conciliado')
        & movtos['FECHA_COBRO_EFECTIVA'].notna()
        & movtos['SUSCRIPCION_ID'].isin(suscr_modulos.index)
    )

    # Filtro por fecha inicial
    if fecha_ini is not None:
        fecha_ini = pd.to_datetime(fecha_ini)
        mask &= movtos['FECHA_COBRO_EFECTIVA'].ge(fecha_ini)

    # Filtro por fecha final inclusiva
    if fecha_fin is not None:
        fecha_fin = pd.to_datetime(fecha_fin) + pd.Timedelta(days=1)
        mask &= movtos['FECHA_COBRO_EFECTIVA'].lt(fecha_fin)

    # Movimientos válidos
    movtos_valor = movtos.loc[mask, ['SUSCRIPCION_ID', 'IMPORTE']].copy()

    # Agregar USUARIO_ID desde suscr_modulos
    movtos_valor = movtos_valor.join(
        suscr_modulos[['USUARIO_ID']],
        on='SUSCRIPCION_ID',
        how='left'
    )

    # Filtrar solo clientes nuevos
    usuarios_clientes_nuevos = df_clientes_nuevos['USUARIO_ID'].dropna().unique()

    movtos_valor = movtos_valor[
        movtos_valor['USUARIO_ID'].isin(usuarios_clientes_nuevos)
    ].copy()

    # Calcular valor por cliente
    valor_por_cliente = (
        movtos_valor
        .groupby('USUARIO_ID', as_index=False)['IMPORTE']
        .sum()
        .rename(columns={'IMPORTE': 'valor_cliente'})
    )

    valor_por_cliente['Valor_real'] = (
        valor_por_cliente['valor_cliente'] / 1.16
    ).round(2)

    # Agregar Valor_real_fact a df_clientes_nuevos
    df_clientes_nuevos = df_clientes_nuevos.merge(
        valor_por_cliente[['USUARIO_ID','Valor_real']],
        on='USUARIO_ID',
        how='left'
    )

    # Clientes sin movimientos quedan en 0
    df_clientes_nuevos['Valor_real'] = (
        df_clientes_nuevos['Valor_real']
        .fillna(0)
        .round(2)
    )
    #---------------------Clasificación de valor de licenciamiento------------------------------
    valor = df_clientes_nuevos['Valor_licenciamiento']

    condiciones_valor = [
        # 1) Menor que $20,000 pesos
        (valor < 20000),
        # CORRECCIÓN: cotas contiguas. Con <= 49999 un valor de 49 999.50 no
        # entraba en ningún rango y caía en 'No aplica'.
        # 2) Entre $20,000 y $49,999 pesos
        (valor >= 20000) & (valor < 50000),
        # 3) Entre $50,000 y $99,999 pesos
        (valor >= 50000) & (valor < 100000),
        # 4) Entre $100,000 y $149,999 pesos
        (valor >= 100000) & (valor < 150000),
        # 5) Entre $150,000 y $199,999 pesos
        (valor >= 150000) & (valor < 200000),
        # 6) Entre $200,000 y $299,999 pesos
        (valor >= 200000) & (valor < 300000),
        # 7) Entre $300,000 y $399,999 pesos
        (valor >= 300000) & (valor < 400000),
        # 8) Mayor que $400,000
        (valor >= 400000),
    ]

    # --- Valores para cada condición
    etiquetas_valor = [
        'Menor que $20 000 pesos', # Caso 1
        'Entre $20 000 y $49 999 pesos', # Caso 2
        'Entre $50 000 y $99 999 pesos', # Caso 3
        'Entre $100 000 y $149 999 pesos', # Caso 4
        'Entre $150 000 y $199 999 pesos', # Caso 5
        'Entre $200 000 y $299 999 pesos', # Caso 6
        'Entre $300 000 y $399 999 pesos', #Caso 7
        'Mayor que $400 000', # Caso 8
    ]

    df_clientes_nuevos['Clasificacion_valor_licenciamiento'] = np.select(condiciones_valor, etiquetas_valor, default='No aplica')
    #-----------------------------------Validación de tipo persona-----------------------------
    df_clientes_nuevos['RFC'] = (
        df_clientes_nuevos['RFC']
        .astype(str)
        .str.strip()
        .str.upper()
    )

    df_clientes_nuevos['Tipo_persona'] = np.where(
        df_clientes_nuevos['RFC'].str.len() == 13,
        'Persona física',
        np.where(
            df_clientes_nuevos['RFC'].str.len() == 12,
            'Persona moral',
            'RFC inválido'
        )
    )
    # ------------------------- Clasificación del semento/tamaño de empresa -------------------------
    num_users= df_clientes_nuevos['Num_usuarios']

    condiciones_tam_empresa = [
        # 1) Micro (1-3)
        (num_users <= 3),
        # 2) Pequeña (4-10)
        (num_users <= 10),
        # 3) PyME baja (11-50)
        (num_users <= 50),
        # 4) Mediana (51-250)
        (num_users <= 250),
        # 8) Grande (>250)
        (num_users > 250),
    ]

    # --- Valores para cada condición
    etiquetas_tam_empresa = [
        'Micro (1-3)', # Caso 1
        'Pequeña (4-10)', # Caso 2
        'PyME baja (11-50)', # Caso 3
        'Mediana (51-250)', #Caso 4
        'Grande (>250)', # Caso 5
    ]

    df_clientes_nuevos['Tamaño_empresa'] = np.select(condiciones_tam_empresa, etiquetas_tam_empresa, default='No aplica')
    # ------------------------- Rango de valor real -------------------------
    valor_generado= df_clientes_nuevos['Valor_real']

    condiciones_rango_val = [
        # 1) < $1k
        (valor_generado < 1000),
        # 2) $1k-$5k
        (valor_generado < 5000),
        # 3) $5k-$20k$20k-$50k
        (valor_generado < 20000),
        # 4) $20k-$50k
        (valor_generado < 50000),
        # CORRECCIÓN: >= en vez de >. Un valor exacto de 50 000 no entraba en
        # ningún rango y caía en 'No aplica'.
        # 8) > $50k
        (valor_generado >= 50000),
    ]

    # --- Valores para cada condición
    etiquetas_rango_val = [
        '< $1k', # Caso 1
        '$1k-$5k', # Caso 2
        '$5k-$20k', # Caso 3
        '$20k-$50k', #Caso 4
        '> $50k', # Caso 5
    ]

    df_clientes_nuevos['Rango_valor'] = np.select(condiciones_rango_val, etiquetas_rango_val, default='No aplica')
    # ------------------------- Rango de número de módulos -------------------------
    num_mods= df_clientes_nuevos['Num_modulos']

    condiciones_rango_mods = [
        # 1) 1 a 5
        (num_mods <= 5),
        # 2) 6 a 10
        (num_mods <= 10),
        # 3) Más de 10
        (num_mods > 10),
    ]

    # --- Valores para cada condición
    etiquetas_rango_mods = [
        '1 a 5', # Caso 1
        '6 a 10', # Caso 2
        'Más de 10', # Caso 3
    ]

    df_clientes_nuevos['Rango_modulos'] = np.select(condiciones_rango_mods, etiquetas_rango_mods, default='No aplica')
    # ------------------------- Clasificación de módulos por su uso y función -------------------------
    operativos = ['inventarios','punto de venta','ventas','en ruta']
    administrativos = ['compras','cuentas por cobrar','cuentas por pagar']
    financieros = ['contabilidad electrónica','bancos','nómina']
    expansion = ['sync-e','administrador de sucursales','ceo móvil']

    # Clasificación de módulos por función/uso
    
    mods_lower = df_clientes_nuevos['Modulos'].fillna('').astype(str).str.lower()

    cond_operativo = mods_lower.apply(lambda x: any(m in x for m in operativos))
    cond_administrativo = mods_lower.apply(lambda x: any(m in x for m in administrativos))
    cond_financiero = mods_lower.apply(lambda x: any(m in x for m in financieros))
    cond_expansion = mods_lower.apply(lambda x: any(m in x for m in expansion))

    df_clientes_nuevos['Tipo_configuracion'] = ''

    df_clientes_nuevos.loc[cond_operativo, 'Tipo_configuracion'] += 'Operativo + '
    df_clientes_nuevos.loc[cond_administrativo, 'Tipo_configuracion'] += 'Administrativo + '
    df_clientes_nuevos.loc[cond_financiero, 'Tipo_configuracion'] += 'Financiero + '
    df_clientes_nuevos.loc[cond_expansion, 'Tipo_configuracion'] += 'Expansión + '

    df_clientes_nuevos['Tipo_configuracion'] = (
        df_clientes_nuevos['Tipo_configuracion']
        .str.rstrip(' +')
    )

    df_clientes_nuevos.loc[
        df_clientes_nuevos['Tipo_configuracion'].eq(''),
        'Tipo_configuracion'
    ] = 'Otros'

    df_clientes_nuevos = df_clientes_nuevos.drop(columns=['RFC'])

    # Derivados de fecha de alta del cliente nuevo
    _mes = pd.to_datetime(df_clientes_nuevos['Fecha'], errors='coerce').dt.month

    nombres_mes = {
        1:'Enero', 2:'Febrero', 3:'Marzo', 4:'Abril', 5:'Mayo', 6:'Junio',
        7:'Julio', 8:'Agosto', 9:'Septiembre', 10:'Octubre', 11:'Noviembre', 12:'Diciembre',
    }
    df_clientes_nuevos['mes'] = _mes.map(nombres_mes)
    df_clientes_nuevos['trimestre']  = ((_mes - 1) // 3 + 1).astype('Int64')
    df_clientes_nuevos['semestre']   = (_mes <= 6).map({True: 1, False: 2}).astype('Int64')

    df_clientes_nuevos['acceso'] = 'si'

    return df_clientes_nuevos