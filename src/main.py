"""
Orquestador principal del pipeline ETL MicroSIP.

Punto de entrada de línea de comandos que coordina la extracción,
transformación y carga (ETL) de los 14 datasets de negocio de MicroSIP
hacia Amazon S3, más el dataset especial ``DesempenoMercadoNuevo`` que
genera particiones mensuales de desempeño de distribuidores.

Uso básico::

    # Procesar todos los datasets base
    python main.py

    # Procesar solo algunos datasets
    python main.py --datasets "Clientes,Candados"

    # Generar desempeño mensual histórico en S3
    python main.py --datasets "DesempenoMercadoNuevo" \\
        --dmn-start 2022-01-01 --dmn-end 2025-12-31 \\
        --dmn-output s3 --dmn-bucket appco-data-raw-bucket-prod \\
        --dmn-prefix raw/desempeno_mercado

    # Simular sin escribir (dry-run)
    python main.py --datasets "DesempenoMercadoNuevo" \\
        --dmn-start 2025-01-01 --dmn-end 2025-12-31 --dmn-dry-run

    # Iniciar el Glue Crawler al terminar
    python main.py --datasets "Clientes,Candados" --start-crawler

Autor: Josué Alejandro Ruiz Chimal
Fecha de creación: 2024-09-03
Versión: 1.2.0
"""

import os
import argparse
import pandas as pd
from pandas.tseries.offsets import MonthEnd
from datetime import datetime

import extracts
import transformations
import boto3
import load
import clientes_nuevos_servicios
from config import Config
from transformations import PersDesempenoDistribuidores

AWS_REGION = Config.AWS_REGION


def start_glue_crawler(crawler_name: str) -> None:
    """Inicia el Glue Crawler de AWS indicado.

    Usa el cliente ``boto3`` de Glue para disparar el crawler. Si el crawler
    ya está en ejecución lo notifica y no lanza error. Si el crawler no
    existe, relanza la excepción para detener el flujo.

    Args:
        crawler_name (str): Nombre exacto del Glue Crawler tal como aparece
            en la consola de AWS Glue.

    Raises:
        glue.exceptions.EntityNotFoundException: Si el crawler no existe en
            la cuenta/región configurada.
    """
    glue = boto3.client("glue", region_name=AWS_REGION)
    try:
        print(f"Iniciando Glue Crawler: {crawler_name} …")
        glue.start_crawler(Name=crawler_name)
        print("✔ Crawler arrancado.")
    except glue.exceptions.CrawlerRunningException:
        print("Crawler ya está corriendo, no se reinicia.")
    except glue.exceptions.EntityNotFoundException:
        print("Crawler no encontrado.")
        raise


def month_range_ms(start_ts: pd.Timestamp, end_ts: pd.Timestamp) -> pd.DatetimeIndex:
    """Genera un rango de fechas con frecuencia de inicio de mes (Month Start).

    Trunca ambos extremos al primer día de su mes respectivo y devuelve
    todos los inicios de mes entre ellos, inclusive.

    Args:
        start_ts (pd.Timestamp): Fecha de inicio del rango.
        end_ts (pd.Timestamp): Fecha de fin del rango.

    Returns:
        pd.DatetimeIndex: Índice con los primeros días de cada mes del rango.
    """
    start_ms = start_ts.replace(day=1)
    end_ms = end_ts.replace(day=1)
    return pd.date_range(start=start_ms, end=end_ms, freq="MS")


def s3_key_for_month(prefix: str, ms: pd.Timestamp) -> str:
    """Construye la clave S3 para la partición mensual de desempeño.

    El patrón de particionamiento es compatible con Hive/Glue:
    ``<prefix>/year=YYYY/month=MM/desempeno.csv.gz``.

    Args:
        prefix (str): Prefijo base en S3 (p. ej. ``"raw/desempeno_mercado"``).
        ms (pd.Timestamp): Fecha que representa el inicio del mes.

    Returns:
        str: Clave S3 completa para el archivo de esa partición mensual.
    """
    return f"{prefix}/year={ms.year}/month={ms.month:02d}/desempeno.csv.gz"


def local_path_for_month(local_dir: str, ms: pd.Timestamp) -> str:
    """Construye la ruta local para la partición mensual de desempeño.

    Refleja la misma estructura de particionamiento Hive que :func:`s3_key_for_month`
    pero en el sistema de archivos local.

    Args:
        local_dir (str): Directorio base para las particiones locales.
        ms (pd.Timestamp): Fecha que representa el inicio del mes.

    Returns:
        str: Ruta de archivo local para la partición mensual.
    """
    return os.path.join(local_dir, f"year={ms.year}", f"month={ms.month:02d}", "desempeno.csv.gz")

def cn_local_path_for_month(local_dir: str, ms: pd.Timestamp) -> str:
    """Construye la ruta local para la partición mensual de Clientes Nuevos.

    Refleja la misma estructura de particionamiento Hive que
    :func:`local_path_for_month` pero con el nombre de archivo y dataset
    correspondiente a Clientes Nuevos.

    Args:
        local_dir (str): Directorio base para las particiones locales.
        ms (pd.Timestamp): Fecha que representa el inicio del mes.

    Returns:
        str: Ruta de archivo local para la partición mensual.
    """
    return os.path.join(
        local_dir,
        f"year={ms.year}",
        f"month={ms.month:02d}",
        "ClientesNuevos.csv.gz"
    )


def cn_s3_key_for_month(prefix: str, ms: pd.Timestamp) -> str:
    """Construye la clave S3 para la partición mensual de Clientes Nuevos.

    El patrón es compatible con Hive/Glue y consistente con
    :func:`s3_key_for_month` de DesempenoMercadoNuevo.

    Args:
        prefix (str): Prefijo base en S3 (p. ej. ``"raw/ClientesNuevos"``).
        ms (pd.Timestamp): Fecha que representa el inicio del mes.

    Returns:
        str: Clave S3 completa para el archivo de esa partición mensual.
    """
    return (
        f"{prefix.rstrip('/')}/"
        f"year={ms.year}/"
        f"month={ms.month:02d}/"
        "ClientesNuevos.csv.gz"
    )


def run_clientes_nuevos(args) -> None:
    """Ejecuta el ETL de Clientes Nuevos para el periodo y distribuidor indicados.

    Extrae los candidatos nuevos en Tradicional y Suscripción, reutiliza los
    stages base (clientes, valor_modulo, modulos_renta, suscripciones,
    movimientos, partners) y aplica la transformación completa de clasificación.
    El resultado se carga con la clave ``raw/ClientesNuevos/ClientesNuevos.csv``.

    Args:
        args (argparse.Namespace): Argumentos de línea de comandos. Los campos
            relevantes son:

            - ``cn_start`` (str): Fecha de inicio ``YYYY-MM-DD``.
            - ``cn_end`` (str): Fecha de fin ``YYYY-MM-DD``.
            - ``cn_distribuidor`` (int): ID del distribuidor (``0`` = global).
            - ``cn_arbol_completo`` (bool): Si ``True`` incluye la jerarquía completa.
            - ``cn_excluir_distribuidor`` (int): ID a excluir (default ``7476``).
    """

    # Validación de fechas
    if not args.cn_start or not args.cn_end:
        print("❗ Debes indicar --cn-start y --cn-end")
        return

    # Validación de salida
    if args.cn_output == "s3":
        if not args.cn_bucket or not args.cn_prefix:
            print("❗ Modo S3 requiere --cn-bucket y --cn-prefix")
            return

    elif args.cn_output == "local":
        if not args.cn_local_dir:
            print("❗ Modo local requiere --cn-local-dir")
            return

    else:
        print("❗ --cn-output debe ser 's3' o 'local'")
        return

    fecha_ini = datetime.strptime(args.cn_start, "%Y-%m-%d").date()
    fecha_fin = datetime.strptime(args.cn_end, "%Y-%m-%d").date()
    id_distribuidor = args.cn_distribuidor or 0
    obtener_arbol = args.cn_arbol_completo
    excluir_id = args.cn_excluir_distribuidor or 7476

    print(
        f"Extrayendo clientes nuevos: {fecha_ini} → {fecha_fin} "
        f"| dist={id_distribuidor} | arbol={obtener_arbol}"
    )

    # Extracciones específicas de Clientes Nuevos
    df_venta_raw = extracts.extract_clientes_nuevos_venta(
        fecha_ini, fecha_fin, id_distribuidor, obtener_arbol, excluir_id
    )

    df_renta_raw = extracts.extract_clientes_nuevos_renta(
        fecha_ini, fecha_fin, id_distribuidor, obtener_arbol, excluir_id
    )

    # Stages reutilizables
    clientes_stage = transformations.transform_clientes_msp(
        extracts.extract_clientes_msp()
    )

    valor_mod_stage = transformations.transform_valor_mod_msp(
        extracts.extract_valor_modulo_msp()
    )

    modulos_renta_stage = transformations.transform_mods_suscripciones_msp(
        extracts.extract_modulos_suscripciones()
    )

    suscripciones_stage = transformations.transform_suscripciones_msp(
        extracts.extract_suscripciones()
    )

    movtos_renta_stage = transformations.transform_movs_suscripciones_msp(
        extracts.extract_mov_suscripciones()
    )

    partners_stage = transformations.transform_partners_msp(
        extracts.extract_partners()
    )

    # Transformación
    df_clientes_nuevos = transformations.transform_clientes_nuevos(
        df_venta_raw=df_venta_raw,
        df_renta_raw=df_renta_raw,
        clientes_stage=clientes_stage,
        valor_mod_stage=valor_mod_stage,
        modulos_renta_stage=modulos_renta_stage,
        suscripciones_stage=suscripciones_stage,
        movtos_renta_stage=movtos_renta_stage,
        partners_stage=partners_stage,
        fecha_ini=fecha_ini,
    )

    # Enriquecimiento de clientes nuevos
    df_enriq_clientes_nuevos = transformations.clientes_nuevos_enriquecido(
        df_clientes_nuevos=df_clientes_nuevos,
        suscripciones_stage=suscripciones_stage,
        movtos_renta_stage=movtos_renta_stage,
        fecha_ini=fecha_ini,
        fecha_fin=fecha_fin,
    )

    # =====================================================
    # PARTICIONADO Y CARGA
    # =====================================================

    df_enriq_clientes_nuevos["Fecha"] = pd.to_datetime(
        df_enriq_clientes_nuevos["Fecha"],
        errors="coerce"
    )

    df_enriq_clientes_nuevos = df_enriq_clientes_nuevos.dropna(
        subset=["Fecha"]
    )

    if df_enriq_clientes_nuevos.empty:
        print("Sin datos de Clientes Nuevos para el periodo indicado.")
        return

    meses_unicos = sorted(
        df_enriq_clientes_nuevos["Fecha"]
        .dt.to_period("M")
        .unique()
    )

    s3 = (
        load.get_s3_client(region_name=AWS_REGION)
        if args.cn_output == "s3"
        else None
    )

    total_escritos = 0
    for periodo in meses_unicos:
        ms = periodo.to_timestamp()

        df_mes = df_enriq_clientes_nuevos[
            df_enriq_clientes_nuevos["Fecha"].dt.to_period("M") == periodo
        ]

        if args.cn_output == "local":
            path = cn_local_path_for_month(args.cn_local_dir, ms)
            load.save_df_csv_gz_local(df_mes, path)
        else:
            key = cn_s3_key_for_month(args.cn_prefix, ms)
            load.upload_df_as_csv_gz(s3, df_mes, args.cn_bucket, key)

        total_escritos += 1

    destino = "S3" if args.cn_output == "s3" else "LOCAL"
    print(
        f"✔ Clientes Nuevos ({destino}): "
        f"particiones escritas {total_escritos}/{len(meses_unicos)}"
    )

def cns_local_path_for_month(local_dir: str, ms: pd.Timestamp) -> str:
    """Ruta local de la partición mensual de Clientes Nuevos de Servicios.

    Misma estructura Hive que :func:`cn_local_path_for_month`, con su propio
    nombre de archivo.
    """
    return os.path.join(
        local_dir,
        f"year={ms.year}",
        f"month={ms.month:02d}",
        "ClientesNuevosServicios.csv.gz"
    )


def cns_s3_key_for_month(prefix: str, ms: pd.Timestamp) -> str:
    """Clave S3 de la partición mensual de Clientes Nuevos de Servicios.

    Misma estructura Hive que :func:`cn_s3_key_for_month`, con su propio
    nombre de archivo.
    """
    return (
        f"{prefix.rstrip('/')}/"
        f"year={ms.year}/"
        f"month={ms.month:02d}/"
        "ClientesNuevosServicios.csv.gz"
    )


def run_clientes_nuevos_servicios(args) -> None:
    """Ejecuta el ETL de Clientes Nuevos de Servicios Complementarios.

    Es **independiente** de :func:`run_clientes_nuevos` (Módulos): no lo llama,
    no comparte su salida y escribe en su propio prefijo. Reutiliza los mismos
    stages base (clientes, suscripciones, movimientos de renta, partners) solo
    como lectura. La lógica está en :mod:`clientes_nuevos_servicios`.

    El reporte se particiona por el mes de ``fecha_nuevo_sc``.

    Args:
        args (argparse.Namespace): Campos relevantes:

            - ``cns_start`` / ``cns_end`` (str): Periodo ``YYYY-MM-DD`` (inclusive).
            - ``cns_distribuidor`` (int): ID del distribuidor (``0`` = global).
            - ``cns_arbol_completo`` (bool): Si ``True`` incluye la jerarquía completa.
            - ``cns_excluir_distribuidor`` (int): ID a excluir (default ``7476``).
            - ``cns_output`` (str): ``"s3"`` o ``"local"``.
            - ``cns_bucket`` / ``cns_prefix``: Destino en S3.
            - ``cns_local_dir``: Destino local.
    """

    # Validación de fechas
    if not args.cns_start or not args.cns_end:
        print("❗ Debes indicar --cns-start y --cns-end")
        return

    # Validación de salida
    if args.cns_output == "s3":
        if not args.cns_bucket or not args.cns_prefix:
            print("❗ Modo S3 requiere --cns-bucket y --cns-prefix")
            return
    elif args.cns_output == "local":
        if not args.cns_local_dir:
            print("❗ Modo local requiere --cns-local-dir")
            return
    else:
        print("❗ --cns-output debe ser 's3' o 'local'")
        return

    fecha_ini = datetime.strptime(args.cns_start, "%Y-%m-%d").date()
    fecha_fin = datetime.strptime(args.cns_end, "%Y-%m-%d").date()
    id_distribuidor = args.cns_distribuidor or 0
    obtener_arbol = args.cns_arbol_completo
    excluir_id = args.cns_excluir_distribuidor or 7476

    print(
        f"Extrayendo clientes nuevos de servicios: {fecha_ini} → {fecha_fin} "
        f"| dist={id_distribuidor} | arbol={obtener_arbol}"
    )

    # Extracciones específicas de Servicios
    ancla = clientes_nuevos_servicios.extract_ancla_servicios()
    suscr_servicios = clientes_nuevos_servicios.extract_suscripciones_servicios()
    relacion_modulos = clientes_nuevos_servicios.extract_relacion_modulos()
    eventos_modulos = clientes_nuevos_servicios.extract_eventos_modulos()
    distribuidores = clientes_nuevos_servicios.extract_distribuidores_filtro(
        id_distribuidor, obtener_arbol
    )

    # Stages reutilizables (solo lectura)
    clientes_stage = transformations.transform_clientes_msp(
        extracts.extract_clientes_msp()
    )
    suscripciones_stage = transformations.transform_suscripciones_msp(
        extracts.extract_suscripciones()
    )
    movtos_renta_stage = transformations.transform_movs_suscripciones_msp(
        extracts.extract_mov_suscripciones()
    )
    partners_stage = transformations.transform_partners_msp(
        extracts.extract_partners()
    )

    # Transformación
    df_cns = clientes_nuevos_servicios.transform_clientes_nuevos_servicios(
        ancla=ancla,
        suscripciones_servicios=suscr_servicios,
        clientes_stage=clientes_stage,
        suscripciones_stage=suscripciones_stage,
        movtos_renta_stage=movtos_renta_stage,
        partners_stage=partners_stage,
        fecha_ini=fecha_ini,
        fecha_fin=fecha_fin,
        relacion_modulos=relacion_modulos,
        eventos_modulos=eventos_modulos,
        excluir_distribuidor_id=excluir_id,
        distribuidores=distribuidores,
    )

    # =====================================================
    # PARTICIONADO Y CARGA
    # =====================================================

    if df_cns.empty:
        print("Sin datos de Clientes Nuevos de Servicios para el periodo indicado.")
        return

    mes_particion = pd.to_datetime(df_cns["fecha_nuevo_sc"]).dt.to_period("M")
    meses_unicos = sorted(mes_particion.unique())

    s3 = (
        load.get_s3_client(region_name=AWS_REGION)
        if args.cns_output == "s3"
        else None
    )

    total_escritos = 0
    for periodo in meses_unicos:
        ms = periodo.to_timestamp()
        df_mes = df_cns[mes_particion == periodo]

        if args.cns_output == "local":
            path = cns_local_path_for_month(args.cns_local_dir, ms)
            load.save_df_csv_gz_local(df_mes, path)
        else:
            key = cns_s3_key_for_month(args.cns_prefix, ms)
            load.upload_df_as_csv_gz(s3, df_mes, args.cns_bucket, key)

        total_escritos += 1

    destino = "S3" if args.cns_output == "s3" else "LOCAL"
    print(
        f"✔ Clientes Nuevos de Servicios ({destino}): "
        f"particiones escritas {total_escritos}/{len(meses_unicos)}"
    )


def run_desempeno_mercado_nuevo(args) -> None:
    """Ejecuta el ETL del dataset ``DesempenoMercadoNuevo`` particionado por mes.

    Para cada mes en el rango ``[dmn-start, dmn-end]``:

    1. Extrae y transforma los datasets de soporte (ValorModulo, Modulos,
       Partners, Consultores) una sola vez para todo el rango.
    2. Genera el DataFrame de desempeño mensual mediante
       :meth:`PersDesempenoDistribuidores.get_desempeno_mensual`.
    3. Escribe la partición en S3 o en disco local según ``--dmn-output``.
    4. Respeta ``--dmn-skip-existing`` para no sobreescribir particiones ya
       presentes y ``--dmn-dry-run`` para simular sin escribir.

    Args:
        args (argparse.Namespace): Argumentos de línea de comandos parseados
            por :func:`main`. Los campos relevantes son:

            - ``dmn_start`` (str): Fecha de inicio en formato ``YYYY-MM-DD``.
            - ``dmn_end`` (str): Fecha de fin en formato ``YYYY-MM-DD``.
            - ``dmn_output`` (str): Destino de salida: ``"s3"`` o ``"local"``.
            - ``dmn_bucket`` (str): Bucket S3 (requerido si ``dmn_output="s3"``).
            - ``dmn_prefix`` (str): Prefijo S3 (requerido si ``dmn_output="s3"``).
            - ``dmn_local_dir`` (str): Directorio base local (requerido si
              ``dmn_output="local"``).
            - ``dmn_regional`` (bool): Si ``True``, calcula la columna ``Zona``.
            - ``dmn_skip_existing`` (bool): Omite meses ya escritos.
            - ``dmn_dry_run`` (bool): Simula sin persistir.
    """
    # Validaciones mínimas de argumentos
    if not args.dmn_start or not args.dmn_end:
        print("❗ Debes indicar --dmn-start y --dmn-end")
        return

    if args.dmn_output == "s3":
        if not args.dmn_bucket or not args.dmn_prefix:
            print("❗ Modo S3 requiere --dmn-bucket y --dmn-prefix")
            return
    elif args.dmn_output == "local":
        if not args.dmn_local_dir:
            print("❗ Modo local requiere --dmn-local-dir")
            return
    else:
        print("❗ --dmn-output debe ser 's3' o 'local'")
        return

    dmn_start_ts = pd.Timestamp(args.dmn_start)
    dmn_end_ts   = pd.Timestamp(args.dmn_end)
    months = month_range_ms(dmn_start_ts, dmn_end_ts)

    # Abrir conexión a Firebird
    db = extracts.FirebirdDB()
    db.connect()
    try:
        # Extraer y transformar datasets de soporte (se reutilizan en todos los meses)
        vm_raw = extracts.extract_valor_modulo_msp()
        valor_mod_stage = transformations.transform_valor_mod_msp(vm_raw)

        mod_raw = extracts.extract_modulos_msp()
        modulos_stage = transformations.transform_modulos_msp(mod_raw)

        partners_raw = extracts.extract_partners()
        partners_stage = transformations.transform_partners_msp(partners_raw)

        consult_raw = extracts.extract_consultores()
        consultores_stage = transformations.transform_consultores_msp(consult_raw)

        # Instanciar el calculador de desempeño
        pers = PersDesempenoDistribuidores(db)

        # Cliente S3 (solo si el destino es S3)
        s3 = load.get_s3_client(region_name=AWS_REGION) if args.dmn_output == "s3" else None

        total_escritos = 0
        for ms in months:
            month_start_date = ms.date()
            month_end_date = (ms + MonthEnd(1)).date()

            # Generar el DataFrame del mes
            df_mes = pers.get_desempeno_mensual(
                month_start_date, month_end_date, args.dmn_regional,
                valor_mod_stage, modulos_stage, partners_stage, consultores_stage
            )

            # Determinar ruta destino y escribir según el modo de salida
            if args.dmn_output == "s3":
                key = s3_key_for_month(args.dmn_prefix, ms)
                exists = load.s3_object_exists(s3, args.dmn_bucket, key)
                if args.dmn_skip_existing and exists:
                    print(f"SKIP existente: s3://{args.dmn_bucket}/{key}")
                    continue
                if args.dmn_dry_run:
                    print(f"DRY-RUN subiría {len(df_mes)} filas a s3://{args.dmn_bucket}/{key}")
                else:
                    load.upload_df_as_csv_gz(s3, df_mes, args.dmn_bucket, key)
                    total_escritos += 1

            else:  # local
                path = local_path_for_month(args.dmn_local_dir, ms)
                exists = load.local_object_exists(path)
                if args.dmn_skip_existing and exists:
                    print(f"SKIP existente local: {path}")
                    continue
                if args.dmn_dry_run:
                    print(f"DRY-RUN guardaría {len(df_mes)} filas en {path}")
                else:
                    load.save_df_csv_gz_local(df_mes, path)
                    total_escritos += 1

        if not args.dmn_dry_run:
            destino = "S3" if args.dmn_output == "s3" else "LOCAL"
            print(f"✔ Desempeño Mercado Nuevo ({destino}): particiones escritas {total_escritos}/{len(months)}")

    finally:
        db.close()


def main() -> None:
    """Punto de entrada principal del pipeline ETL.

    Parsea los argumentos de línea de comandos, ejecuta los datasets
    base seleccionados (extract → transform → load) y, si se solicitó,
    también el dataset ``DesempenoMercadoNuevo`` y/o el inicio del
    Glue Crawler.

    Datasets base disponibles (14 en total):

    ==================== =========================================================
    Nombre               Descripción
    ==================== =========================================================
    Clientes             Maestro de clientes/usuarios de MicroSIP
    Modulos              Catálogo de módulos/sistemas
    Candados             Licencias activas (renta y propiedad)
    ValorModulo          Precio por módulo y tipo de licencia
    Partners             Distribuidores/partners con información de zona
    Consultores          Consultores por distribuidor (PIN, rol, estatus)
    Suscripciones        Suscripciones activas con forma de pago y frecuencia
    MovSuscripciones     Movimientos de renta (activación, renovación, etc.)
    Pedidos              Pedidos de sistemas con estatus
    PedidosDetalle       Detalle de transacciones en pedidos
    Cancelaciones        Historial de cancelaciones con antigüedad
    ModulosSuscripciones Módulos contratados por suscripción
    DetalleClienteSuscripciones Detalles de activaciones/reactivaciones por cliente
    MovCandados          Movimientos de candados (transferencias, cambios de estatus)
    ==================== =========================================================

    El dataset especial ``DesempenoMercadoNuevo`` requiere los parámetros
    ``--dmn-*`` y genera particiones mensuales de indicadores de mercado nuevo.

    El dataset especial ``ClientesNuevosServicios`` (Clientes Nuevos de Servicios
    Complementarios) requiere los parámetros ``--cns-*``, solo corre si se pide en
    ``--datasets`` y es independiente de ``ClientesNuevos`` (Módulos). Escribe una
    partición por mes de ``fecha_nuevo_sc`` en ``raw/ClientesNuevosServicios/``.
    Se corre un mes a la vez, porque ``valor_real`` suma los cobros de todo el rango.
    Ver :func:`run_clientes_nuevos_servicios`.
    """
    parser = argparse.ArgumentParser(
        description="Pipeline ETL MicroSIP → S3. Extrae datos de Firebird, "
                    "aplica transformaciones y los carga en Amazon S3."
    )
    parser.add_argument(
        "--datasets", "-d",
        help="Lista de datasets a procesar separados por coma. "
             "Ej: Clientes,Candados,DesempenoMercadoNuevo",
        type=str,
        default=None
    )
    parser.add_argument(
        "--start-crawler",
        action="store_true",
        help="Arranca el Glue Crawler al terminar el ETL"
    )
    parser.add_argument(
        "--crawler-name",
        type=str,
        default=None,
        help="Nombre del Glue Crawler. Por defecto usa Config.GLUE_CRAWLER_NAME"
    )

    # --- Parámetros del dataset ClientesNuevos ---
    parser.add_argument(
        "--cn-start",
        type=str,
        help="Fecha de inicio del reporte de Clientes Nuevos (YYYY-MM-DD)"
    )
    parser.add_argument(
        "--cn-end",
        type=str,
        help="Fecha de fin del reporte de Clientes Nuevos (YYYY-MM-DD)"
    )
    parser.add_argument(
        "--cn-distribuidor",
        type=int,
        default=0,
        help="ID del distribuidor para Clientes Nuevos (0 = global, sin filtro)"
    )
    parser.add_argument(
        "--cn-arbol-completo",
        action="store_true",
        help="Incluir árbol completo del distribuidor en Clientes Nuevos"
    )
    parser.add_argument(
        "--cn-excluir-distribuidor",
        type=int,
        default=7476,
        help="ID del distribuidor a excluir en Clientes Nuevos (default: 7476)"
    )

    parser.add_argument(
        "--cn-output",
        type=str,
        choices=["s3", "local"],
        default="local",
        help="Destino de salida de Clientes Nuevos: 's3' o 'local'"
    )
    parser.add_argument(
        "--cn-bucket",
        type=str,
        help="Bucket S3 para Clientes Nuevos"
    )

    parser.add_argument(
        "--cn-prefix",
        type=str,
        default="raw/ClientesNuevos",
        help="Prefijo S3 para Clientes Nuevos"
    )

    parser.add_argument(
        "--cn-local-dir",
        type=str,
        default="loads_local/ClientesNuevos",
        help="Directorio local para exportar Clientes Nuevos"
    )

    # --- Parámetros del dataset ClientesNuevosServicios ---
    parser.add_argument(
        "--cns-start",
        type=str,
        help="Fecha de inicio del reporte de Clientes Nuevos de Servicios (YYYY-MM-DD)"
    )
    parser.add_argument(
        "--cns-end",
        type=str,
        help="Fecha de fin del reporte de Clientes Nuevos de Servicios (YYYY-MM-DD)"
    )
    parser.add_argument(
        "--cns-distribuidor",
        type=int,
        default=0,
        help="ID del distribuidor para Clientes Nuevos de Servicios (0 = global, sin filtro)"
    )
    parser.add_argument(
        "--cns-arbol-completo",
        action="store_true",
        help="Incluir árbol completo del distribuidor en Clientes Nuevos de Servicios"
    )
    parser.add_argument(
        "--cns-excluir-distribuidor",
        type=int,
        default=7476,
        help="ID del distribuidor a excluir en Clientes Nuevos de Servicios (default: 7476)"
    )
    parser.add_argument(
        "--cns-output",
        type=str,
        choices=["s3", "local"],
        default="local",
        help="Destino de salida de Clientes Nuevos de Servicios: 's3' o 'local'"
    )
    parser.add_argument(
        "--cns-bucket",
        type=str,
        help="Bucket S3 para Clientes Nuevos de Servicios"
    )
    parser.add_argument(
        "--cns-prefix",
        type=str,
        default="raw/ClientesNuevosServicios",
        help="Prefijo S3 para Clientes Nuevos de Servicios"
    )
    parser.add_argument(
        "--cns-local-dir",
        type=str,
        default="loads_local/ClientesNuevosServicios",
        help="Directorio local para exportar Clientes Nuevos de Servicios"
    )

    # --- Parámetros del dataset DesempenoMercadoNuevo ---
    parser.add_argument(
        "--dmn-start",
        type=str,
        help="Fecha de inicio del rango de desempeño (YYYY-MM-DD)"
    )
    parser.add_argument(
        "--dmn-end",
        type=str,
        help="Fecha de fin del rango de desempeño (YYYY-MM-DD)"
    )

    # Salida S3
    parser.add_argument("--dmn-bucket", type=str, help="Bucket S3 destino")
    parser.add_argument(
        "--dmn-prefix",
        type=str,
        help="Prefijo S3 de destino (ej: raw/desempeno_mercado)"
    )

    # Salida local
    parser.add_argument(
        "--dmn-output",
        choices=["s3", "local"],
        default="s3",
        help="Destino de salida: 's3' o 'local' (por defecto: s3)"
    )
    parser.add_argument(
        "--dmn-local-dir",
        type=str,
        help="Directorio base local para particiones (requiere --dmn-output=local)"
    )

    # Opciones adicionales
    parser.add_argument(
        "--dmn-regional",
        action="store_true",
        help="Incluir la columna 'Zona' (requiere datos de regional en partners)"
    )
    parser.add_argument(
        "--dmn-skip-existing",
        action="store_true",
        help="Omite meses ya escritos para ejecuciones incrementales"
    )
    parser.add_argument(
        "--dmn-dry-run",
        action="store_true",
        help="Simula el proceso sin escribir ningún archivo"
    )

    args = parser.parse_args()

    # Construir conjunto de datasets seleccionados (None = todos los base)
    selected = None
    if args.datasets:
        selected = {x.strip() for x in args.datasets.split(",")}

    # Mapa de datasets base: (nombre, función_extracción, función_transformación)
    datasets = [
        ("Clientes",                    extracts.extract_clientes_msp,                  transformations.transform_clientes_msp),
        ("Modulos",                     extracts.extract_modulos_msp,                   transformations.transform_modulos_msp),
        ("Candados",                    extracts.extract_candados_msp,                  transformations.transform_candados_msp),
        ("ValorModulo",                 extracts.extract_valor_modulo_msp,              transformations.transform_valor_mod_msp),
        ("Partners",                    extracts.extract_partners,                      transformations.transform_partners_msp),
        ("Consultores",                 extracts.extract_consultores,                   transformations.transform_consultores_msp),
        ("Suscripciones",               extracts.extract_suscripciones,                 transformations.transform_suscripciones_msp),
        ("MovSuscripciones",            extracts.extract_mov_suscripciones,             transformations.transform_movs_suscripciones_msp),
        ("Pedidos",                     extracts.extract_pedidos,                       transformations.transform_pedidos_msp),
        ("PedidosDetalle",              extracts.extract_pedidos_det,                   transformations.transform_pedidos_det_msp),
        ("Cancelaciones",               extracts.extract_cancelaciones,                 transformations.transform_cancelaciones_msp),
        ("ModulosSuscripciones",        extracts.extract_modulos_suscripciones,         transformations.transform_mods_suscripciones_msp),
        ("DetalleClienteSuscripciones", extracts.extract_detalle_clientes_suscripciones, transformations.transform_detalle_clientes_suscripcion),
        ("MovCandados",                 extracts.extract_mov_candados,                  transformations.transform_mov_candados),
    ]

    # Ejecutar los datasets base seleccionados
    for name, extract_fn, transform_fn in datasets:
        if selected and name not in selected:
            print(f"Omitiendo ETL de {name}")
            continue
        print(f"Iniciando ETL de {name}…")
        df_raw   = extract_fn()
        df_stage = transform_fn(df_raw)
        key = f"raw/{name}/{name}.csv"
        load.export_data(df_stage, key)
    print("✔ ETL datasets base completado.")

    # Ejecutar el dataset especial ClientesNuevos si fue solicitado
    if selected and "ClientesNuevos" in selected:
        print("Iniciando ETL de Clientes Nuevos…")
        run_clientes_nuevos(args)
        print("✔ ETL Clientes Nuevos completado.")

    # Ejecutar el dataset especial ClientesNuevosServicios si fue solicitado.
    # Independiente de ClientesNuevos (Módulos): pueden pedirse juntos o por separado.
    if selected and "ClientesNuevosServicios" in selected:
        print("Iniciando ETL de Clientes Nuevos de Servicios Complementarios…")
        run_clientes_nuevos_servicios(args)
        print("✔ ETL Clientes Nuevos de Servicios completado.")

    # Ejecutar el dataset especial DesempenoMercadoNuevo si fue solicitado
    if selected and "DesempenoMercadoNuevo" in selected:
        print("Iniciando ETL de Desempeño de Mercado Nuevo…")
        run_desempeno_mercado_nuevo(args)
        print("✔ ETL Desempeño de Mercado Nuevo completado.")

    # Iniciar el Glue Crawler si se solicitó
    if args.start_crawler:
        crawler_name = args.crawler_name or Config.GLUE_CRAWLER_NAME
        if not crawler_name:
            raise RuntimeError("Nombre del Glue Crawler no definido")
        start_glue_crawler(crawler_name)


if __name__ == "__main__":
    main()
