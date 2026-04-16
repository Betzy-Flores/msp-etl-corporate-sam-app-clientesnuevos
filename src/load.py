"""
Módulo de carga de datos del pipeline ETL MicroSIP.

Gestiona la serialización de DataFrames de pandas a formato CSV comprimido
(``CSV.GZ``) y su persistencia, ya sea en Amazon S3 o en disco local. Toda
la compresión se realiza en memoria para evitar archivos temporales.

Estructura de destino en S3::

    s3://<bucket>/raw/<dataset>/<dataset>.csv.gz          # datasets base
    s3://<bucket>/<prefix>/year=YYYY/month=MM/desempeno.csv.gz  # desempeño mensual

Dependencias externas:
    - ``boto3``: SDK de AWS para Python.
    - ``pandas``: manipulación de DataFrames.

Autor: Josué Alejandro Ruiz Chimal
Fecha de creación: 2024-09-03
Versión: 1.2.0
"""

import os
import io
import gzip
import boto3
import pandas as pd

from config import Config


class CsvLoader:
    """Exportador de DataFrames a CSV.GZ con destino automático (S3 o local).

    En el constructor detecta si existe un bucket S3 configurado. Si existe,
    crea el cliente ``boto3`` y todas las exportaciones van a S3; de lo
    contrario crea la carpeta ``loads/`` local y escribe ahí.

    La ruta de destino en S3 sigue el patrón::

        raw/<nombre_dataset>/<nombre_dataset>.csv.gz

    Atributos:
        _bucket (str): Nombre del bucket S3 obtenido de la variable de entorno
            ``S3_BUCKET`` o de :attr:`Config.S3_BUCKET`.
        _s3: Cliente ``boto3`` de S3; solo se inicializa si ``_bucket`` está definido.
    """

    def __init__(self) -> None:
        """Inicializa el cargador detectando el destino (S3 o local).

        Lee el nombre del bucket desde la variable de entorno ``S3_BUCKET``
        o desde :attr:`Config.S3_BUCKET`. Si hay bucket disponible crea el
        cliente S3; de lo contrario prepara el directorio local ``loads/``.
        """
        self._bucket = os.environ.get("S3_BUCKET", Config.S3_BUCKET)
        if self._bucket:
            self._s3 = boto3.client("s3")
        else:
            os.makedirs("loads", exist_ok=True)

    def export(self, df: pd.DataFrame, key: str) -> None:
        """Serializa un DataFrame a CSV.GZ y lo persiste en S3 o en disco.

        El flujo interno es:
        1. Copia el DataFrame para no modificar el original.
        2. Convierte a CSV en memoria (UTF-8).
        3. Comprime con gzip en memoria.
        4. Deriva la ruta de destino: ``raw/<base>/<base>.csv.gz``.
        5. Sube a S3 o guarda en disco local según la configuración.

        Args:
            df (pd.DataFrame): DataFrame a exportar.
            key (str): Clave de referencia (p. ej. ``"raw/Clientes/Clientes.csv"``).
                Solo se usa el nombre de archivo sin extensión para construir
                la ruta final.
        """
        df = df.copy()

        # Serializar a CSV en memoria
        csv_buffer = io.StringIO()
        df.to_csv(csv_buffer, index=False, encoding="utf-8")
        csv_data = csv_buffer.getvalue().encode("utf-8")

        # Comprimir con gzip en memoria
        gzip_buffer = io.BytesIO()
        with gzip.GzipFile(fileobj=gzip_buffer, mode="wb") as gz:
            gz.write(csv_data)
        gzip_buffer.seek(0)

        # Construir ruta final: raw/{dataset}/{dataset}.csv.gz
        base = os.path.splitext(os.path.basename(key))[0]
        out_key = f"raw/{base}/{base}.csv.gz"

        # Subir a S3 o guardar localmente
        if self._bucket:
            print(f"→ Subiendo CSV.GZ a s3://{self._bucket}/{out_key}")
            self._s3.put_object(
                Bucket=self._bucket,
                Key=out_key,
                Body=gzip_buffer.getvalue(),
                ContentType="application/gzip"
            )
            print("✔ Subida completada.")
        else:
            path = os.path.join("loads", out_key)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as f:
                f.write(gzip_buffer.getvalue())
            print(f"✔ Guardado local en {path}")


def export_data_exact(df: pd.DataFrame, out_key: str) -> str:
    """Sube un DataFrame a S3 usando exactamente la clave proporcionada.

    A diferencia de :class:`CsvLoader`, no modifica ni normaliza la clave;
    la usa tal cual. Diseñada para particionamiento mensual donde la ruta
    ya viene formateada (p. ej. ``raw/desempeno_mercado/year=2025/month=01/desempeno.csv.gz``).

    Args:
        df (pd.DataFrame): DataFrame a exportar.
        out_key (str): Clave S3 completa; debe terminar en ``.csv.gz``.

    Returns:
        str: URI de S3 resultante (``s3://<bucket>/<out_key>``) si la subida
            fue exitosa, o la ruta local si no hay bucket configurado.
    """
    df = df.copy()
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False, encoding="utf-8")
    csv_data = csv_buffer.getvalue().encode("utf-8")

    gzip_buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=gzip_buffer, mode="wb") as gz:
        gz.write(csv_data)
    gzip_buffer.seek(0)

    if _loader._bucket:
        print(f"→ Subiendo CSV.GZ a s3://{_loader._bucket}/{out_key}")
        _loader._s3.put_object(
            Bucket=_loader._bucket,
            Key=out_key,
            Body=gzip_buffer.getvalue(),
            ContentType="text/csv",
            ContentEncoding="gzip"
        )
        print("✔ Subida completada.")
        return f"s3://{_loader._bucket}/{out_key}"
    else:
        path = os.path.join("loads", out_key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(gzip_buffer.getvalue())
        print(f"✔ Guardado local en {path}")
        return path


# ---------------------------------------------------------------------------
# Compatibilidad: CSV local plano (legado)
# ---------------------------------------------------------------------------

def export_csv_data(data: pd.DataFrame, filename: str) -> None:
    """Exporta un DataFrame a un archivo CSV plano en disco (función legado).

    Guarda el archivo con codificación ``ISO8859-1`` para mantener
    compatibilidad con herramientas que esperan ese encoding. Crea los
    directorios intermedios si no existen.

    Args:
        data (pd.DataFrame): DataFrame a exportar.
        filename (str): Ruta de destino del archivo ``.csv``.
    """
    print(f"Almacenando datos de: {filename} en CSV local...")
    try:
        parent = os.path.dirname(filename)
        if parent:
            os.makedirs(parent, exist_ok=True)
        data.to_csv(filename, encoding='ISO8859-1', index=False)
        print(f"Datos almacenados en {filename} correctamente!")
    except Exception as e:
        print("Ha ocurrido el siguiente error al guardar los datos:", str(e))


# ---------------------------------------------------------------------------
# CSV.GZ local (gzip)
# ---------------------------------------------------------------------------

def save_df_csv_gz_local(df: pd.DataFrame, path: str, encoding: str = "utf-8") -> str:
    """Guarda un DataFrame como CSV comprimido (gzip) en disco local.

    Utiliza la compresión nativa de pandas para escribir directamente en
    formato ``.csv.gz``. Crea todos los directorios intermedios necesarios.

    Args:
        df (pd.DataFrame): DataFrame a guardar.
        path (str): Ruta de destino del archivo ``.csv.gz``.
        encoding (str): Codificación de caracteres. Por defecto ``"utf-8"``.

    Returns:
        str: La misma ruta ``path`` recibida como argumento.
    """
    print(f"Guardando CSV.gz local: {path}")
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)

    df.to_csv(path, index=False, encoding=encoding, compression='gzip')
    print(f"✔ Guardado: {path}")
    return path


def local_object_exists(path: str) -> bool:
    """Verifica si un archivo existe en el sistema de archivos local.

    Args:
        path (str): Ruta absoluta o relativa del archivo a comprobar.

    Returns:
        bool: ``True`` si el archivo existe, ``False`` en caso contrario.
    """
    return os.path.exists(path)


# ---------------------------------------------------------------------------
# Utilidades S3
# ---------------------------------------------------------------------------

def get_s3_client(region_name: str = None):
    """Crea y devuelve un cliente de Amazon S3.

    Args:
        region_name (str | None): Región AWS (p. ej. ``"us-west-2"``). Si es
            ``None`` boto3 usa la región configurada en el entorno.

    Returns:
        boto3.client: Cliente S3 listo para usar.
    """
    return boto3.client("s3", region_name=region_name)


def s3_object_exists(s3, bucket: str, key: str) -> bool:
    """Comprueba si un objeto existe en un bucket de S3.

    Realiza una petición ``head_object``; si la clave no existe S3 lanza
    una excepción que se captura y devuelve ``False``.

    Args:
        s3: Cliente S3 de boto3 (obtenido con :func:`get_s3_client`).
        bucket (str): Nombre del bucket S3.
        key (str): Clave del objeto dentro del bucket.

    Returns:
        bool: ``True`` si el objeto existe, ``False`` si no.
    """
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except Exception:
        return False


def upload_df_as_csv_gz(s3, df: pd.DataFrame, bucket: str, key: str,
                        encoding: str = "utf-8") -> str:
    """Sube un DataFrame como CSV comprimido (gzip) directamente a S3.

    Serializa el DataFrame a CSV en memoria, lo comprime con gzip (también
    en memoria) y lo sube a S3 con los metadatos ``ContentType: text/csv``
    y ``ContentEncoding: gzip`` para que las herramientas de consulta
    (Athena, Glue) puedan descomprimirlo transparentemente.

    Args:
        s3: Cliente S3 de boto3 (obtenido con :func:`get_s3_client`).
        df (pd.DataFrame): DataFrame a subir.
        bucket (str): Nombre del bucket S3 de destino.
        key (str): Clave (ruta) dentro del bucket; debe terminar en ``.csv.gz``.
        encoding (str): Codificación de caracteres del CSV. Por defecto ``"utf-8"``.

    Returns:
        str: URI de S3 completa: ``s3://<bucket>/<key>``.
    """
    print(f"Subiendo CSV.gz a s3://{bucket}/{key} ...")

    # Serializar a CSV en memoria
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False, encoding=encoding)
    csv_bytes = csv_buffer.getvalue().encode(encoding)

    # Comprimir con gzip en memoria
    gz_buffer = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=gz_buffer) as gz:
        gz.write(csv_bytes)
    gz_buffer.seek(0)

    # Subir a S3 con metadatos de compresión
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=gz_buffer.getvalue(),
        ContentType="text/csv",
        ContentEncoding="gzip"
    )
    print(f"✔ Subido: s3://{bucket}/{key}")
    return f"s3://{bucket}/{key}"


# ---------------------------------------------------------------------------
# Instancia global del cargador (patrón singleton simple)
# ---------------------------------------------------------------------------

_loader = CsvLoader()


def export_data(df: pd.DataFrame, key: str) -> None:
    """Alias principal de exportación; delega en la instancia global de :class:`CsvLoader`.

    Función de entrada recomendada para exportar cualquier dataset base del
    pipeline. Internamente usa :meth:`CsvLoader.export`.

    Args:
        df (pd.DataFrame): DataFrame a exportar.
        key (str): Clave de referencia del dataset
            (p. ej. ``"raw/Clientes/Clientes.csv"``).
    """
    _loader.export(df, key)
