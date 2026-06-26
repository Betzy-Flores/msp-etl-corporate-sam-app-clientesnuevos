"""
Módulo de configuración global del pipeline ETL MicroSIP.

Centraliza las credenciales de conexión a Firebird, el nombre del bucket S3
y los parámetros por defecto de los servicios AWS (región y Glue Crawler).

.. note::
    Las credenciales de Firebird están definidas como atributos de clase para
    facilitar el desarrollo local. En entornos productivos se recomienda
    reemplazarlas por variables de entorno o AWS Secrets Manager.

Autor: Josué Alejandro Ruiz Chimal
Fecha de creación: 2024-09-03
Versión: 1.0.0
"""

import os


class Config:
    """Parámetros de configuración global del pipeline ETL.

    Agrupa en un único objeto todas las constantes necesarias para conectarse
    a la base de datos Firebird de MicroSIP, al bucket S3 de destino y a los
    servicios AWS de análisis (Glue Crawler).

    Atributos de clase:
        FIREBIRD_HOST (str): Dirección IP o nombre de host del servidor Firebird.
        FIREBIRD_PORT (int): Puerto TCP de escucha del servidor Firebird (por defecto 3050).
        FIREBIRD_DATABASE (str): Ruta completa al archivo de base de datos ``.fdb``.
        FIREBIRD_USER (str): Usuario con permisos de lectura en Firebird.
        FIREBIRD_PASSWORD (str): Contraseña del usuario Firebird.
        CHARSET (str): Juego de caracteres usado en la conexión (``ISO8859_1``).
        S3_BUCKET (str): Nombre del bucket S3 donde se depositan los archivos CSV.GZ.
        AWS_REGION (str): Región AWS; se lee de la variable de entorno ``AWS_REGION``
            o se usa ``us-west-2`` como valor por defecto.
        GLUE_CRAWLER_NAME (str): Nombre del Glue Crawler; se lee de la variable de
            entorno ``GLUE_CRAWLER_NAME`` o se usa el nombre del ambiente de desarrollo.
    """

    # --- Conexión a Firebird ---
    FIREBIRD_HOST: str = 'localhost'
    FIREBIRD_PORT: int = 3050
    FIREBIRD_DATABASE: str = 'C:\\Firebird\\CANDADOS01JUN2026.FDB'
    FIREBIRD_USER: str = 'SYSDBA'
    FIREBIRD_PASSWORD: str = 'S1s#DbA0*'
    CHARSET: str = 'ISO8859_1'

    # --- AWS S3 ---
    S3_BUCKET: str = 'appco-data-raw-bucket-prod'

    # --- AWS / Glue (leen de variable de entorno con fallback a valor por defecto) ---
    AWS_REGION: str = os.environ.get("AWS_REGION", "us-west-2")
    GLUE_CRAWLER_NAME: str = os.environ.get(
        "GLUE_CRAWLER_NAME",
        "infra-dev-analitica-raw-crawler"
    )
