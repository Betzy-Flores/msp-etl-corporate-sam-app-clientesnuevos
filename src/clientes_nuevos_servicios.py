"""
Clientes Nuevos de Servicios Complementarios.

Métrica **independiente** de Clientes Nuevos de Módulos: no la modifica, no la
reemplaza y no se mezcla con ella. Las reglas acordadas están en
``REGLAS_Clientes_Nuevos_Servicios.md``.

**Definición (historial previo, acordada 2026-11-19):** un cliente es nuevo en
servicios complementarios el día de su **primer pago de un servicio
complementario**, buscado en toda su historia, siempre que **antes** de ese día
(estrictamente antes; el mismo día no cuenta) no tuviera ninguna relación con
Módulos. Sustituye a la regla de "exclusividad al corte" del 2026-11-18.

* Servicio complementario = cualquier suscripción **excepto** ``SI`` (Módulos) y
  ``AG`` (agrupador de pagos). El filtro se hace siempre por **código** en SQL,
  nunca por el nombre traducido de ``extract_suscripciones`` (ahí ``AG`` llega
  sin traducir; si algún día se tradujera, filtrar por nombre colaría el
  agrupador al valor real y lo duplicaría).
* **Relación con Módulos** (ver :func:`extract_relacion_modulos`), aunque no se
  haya pagado:

  - un candado de cualquier estatus (normal, pendiente de recibir, robado,
    desechado...), ambiente o uso (compra o renta), **excepto evaluación**;
  - un movimiento de candado no cancelado a su nombre (``MOVTOS.USUARIO_ID``),
    aunque el candado hoy sea de otro, **excepto** los de candados de
    evaluación. Es la señal con la que ``USUARIOS_NUEVOS_PER`` ancla a los
    nuevos tradicionales de Módulos;
  - una suscripción de Módulos (``SI``) en cualquier estatus, incluidas las
    pendientes por activar y las de $0.

* **Evaluación no cuenta** (``CANDADOS.USO = 'E'``): según el DM1 es un candado
  de prueba, con fecha de expiración, sin sistemas y monousuario. Quien solo
  evaluó fue prospecto, no cliente de Módulos. Es el mismo trato que les da
  Clientes Nuevos de Módulos por suscripción (solo cuenta candados con
  sistemas); tradicional sí los cuenta (``USUARIOS_NUEVOS_PER`` no filtra uso)
  y esa diferencia es deliberada.
* **Filas de tránsito (``tipo_nuevo = 'Módulos'``, acordado 2026-11-20):** de
  los que el historial previo descarta, se reportan los que tuvieron su
  primera relación con Módulos en el **mismo año calendario** que su primer
  pago de servicios: llegaron ese año por Módulos y el servicio vino junto.
  No son nuevos de servicios, pero el consolidado los necesita para ver a los
  nuevos de Módulos que el reporte de Módulos no captó (reglas anteriores a
  septiembre) y a los que siguen esperando su primer pago de Módulos. Los de
  relación en un año anterior son clientes antiguos (venta cruzada) y no salen.
  Los nuevos de servicios llevan ``tipo_nuevo = 'Servicios'``.
* **Hechos de Módulos al corte** (``fecha_corte`` = fin del periodo): primera
  relación, primer pago y número de pagos de Módulos (suscripciones ``SI``) y
  la fecha de cancelación si todas sus ``SI`` quedaron canceladas sin pago.
  Todo filtrado con fecha ≤ corte, para que cada mes refleje lo que se sabía en
  su corte. Ver :func:`extract_eventos_modulos`. La carga inicial del histórico
  usa un solo corte (la fecha del respaldo) con ``fecha_corte_hechos``.
* **Sin duplicar con Módulos:** el pipeline no lee la lista de nuevos de
  Módulos (``clientesnuevos``). La vista consolidada de Athena cruza con ella,
  deja una fila por cliente y asigna ``compro_modulos``, ``es_nuevo_modulos``
  y ``estatus_nuevo``. Módulos no se toca.
* La regla compara cada cliente contra **su propia** fecha de primer pago, no
  contra el corte. Por eso se cumple que "correr mes por mes = correr el rango
  completo" en la lista de clientes (los hechos de Módulos sí dependen del
  corte, a propósito).
* El periodo no cambia la fecha del primer pago: solo decide quién aparece en
  el reporte y qué cobros se suman en ``valor_real``.

Reutiliza **sin modificar** tres funciones de :mod:`transformations`
(``normaliza_nombre``, ``_buscar_historial_nombre`` y ``_enriquecer_info_cliente``),
que llevan un comentario de función compartida.

Funciones públicas:

==================================== =================================================
Función                              Qué hace
==================================== =================================================
extract_ancla_servicios              Primer pago de servicios por cliente (toda la historia)
extract_suscripciones_servicios      Suscripciones de servicios, filtradas por código
extract_relacion_modulos             Primera relación de cada cliente con Módulos
extract_eventos_modulos              Altas, pagos y movimientos de estado de las SI
extract_distribuidores_filtro        IDs del distribuidor (o de su árbol) a reportar
transform_clientes_nuevos_servicios  Construye el reporte final
==================================== =================================================
"""

from typing import Optional, Set

import pandas as pd

import transformations as T
from database import FirebirdDB


# Códigos de TIPO_SUSCRIPCION que NO son servicio complementario.
CODIGOS_EXCLUIDOS = ("SI", "AG")

COLUMNAS_REPORTE = [
    "usuario_id", "fecha_nuevo_sc", "cliente", "ramo", "giro", "ciudad",
    "distribuidor_id", "partner", "regional", "listado_servicios",
    "suscripciones_servicios", "frecuencia", "valor_real",
    # 2026-11-20: columnas nuevas, SIEMPRE al final. La tabla de Athena lee el CSV
    # por posición (LazySimpleSerDe): agregarlas en medio desacomodaría las
    # particiones ya cargadas.
    "tipo_nuevo", "fecha_primera_relacion_modulos", "fuente_relacion_modulos",
    "fecha_primer_pago_modulos", "pagos_modulos", "fecha_cancelacion_modulos",
    "fecha_corte",
]

TIPO_SERVICIOS = "Servicios"
TIPO_TRANSITO = "Módulos"

# MOVTOS_RENTA.TIPO que cambian el estado de una suscripción (verificado 2026-11-20
# contra movsuscripciones.tipo_movimiento): A Activación, R Renovación,
# S Reactivación, C Cancelación. I (Incremento) no cambia el estado.
TIPOS_ESTADO = ("A", "R", "S", "C")


# =============================================================================
# EXTRACCIÓN
# =============================================================================

def extract_ancla_servicios() -> pd.DataFrame:
    """Extrae el primer pago de servicios complementarios de cada cliente.

    Es la misma consulta de ``extract_clientes_nuevos_renta`` con dos cambios:

    * el ``JOIN CANDADOS ... USO='r'`` (que deja solo Módulos) se cambia por
      ``TIPO_SUSCRIPCION NOT IN ('SI','AG')``;
    * no filtra periodo, casa matriz ni distribuidor: devuelve **toda la base y
      toda la historia**. Esos filtros se aplican después, en
      :func:`transform_clientes_nuevos_servicios`, porque el filtro de
      re-registros necesita saber quién ha pagado servicios alguna vez.

    Un movimiento es pago si: ``ESTATUS_MOVTO='A'``, ``ESTATUS_PROCESO='A'``,
    ``IMPORTE > 0``, tiene fecha de cobro (propia o del agrupador) y quedó
    facturado (folio propio o agrupador).

    Returns:
        pd.DataFrame: Una fila por cliente con ``USUARIO_ID``, ``MOVTO_RENTA_ID``,
        ``SUSCRIPCION_ID``, ``TIPO_SUSCRIPCION`` (código), ``FECHA_COBRO``
        (fecha del primer pago) y ``DISTRIBUIDOR_ID`` (el del movimiento del
        primer pago; si no tiene, el del cliente).

    Raises:
        RuntimeError: Si la consulta falla o no devuelve filas. Un ancla vacía
            nunca es válida y produciría un reporte en blanco.
    """
    excluidos = ", ".join(f"'{c}'" for c in CODIGOS_EXCLUIDOS)
    sql = f"""
        SELECT T.USUARIO_ID, T.MOVTO_RENTA_ID, T.SUSCRIPCION_ID, T.TIPO_SUSCRIPCION,
               T.FECHA_COBRO, T.DISTRIBUIDOR_ID
        FROM (
            SELECT S.USUARIO_ID, MR.MOVTO_RENTA_ID, MR.SUSCRIPCION_ID, S.TIPO_SUSCRIPCION,
                   COALESCE(MR.FECHA_COBRO, AGR.FECHA_COBRO)       AS FECHA_COBRO,
                   COALESCE(M.DISTRIBUIDOR_ID, U.DISTRIBUIDOR_ID)  AS DISTRIBUIDOR_ID,
                   ROW_NUMBER() OVER (
                       PARTITION BY S.USUARIO_ID
                       ORDER BY COALESCE(MR.FECHA_COBRO, AGR.FECHA_COBRO), MR.MOVTO_RENTA_ID
                   ) AS RN
            FROM MOVTOS_RENTA MR
            JOIN SUSCRIPCIONES S ON S.SUSCRIPCION_ID = MR.SUSCRIPCION_ID
            JOIN USUARIOS      U ON U.USUARIO_ID     = S.USUARIO_ID
            LEFT JOIN MOVTOS   M ON M.MOVTO_ID       = MR.MOVTO_ID
            LEFT JOIN MOVTOS_RENTA AGR ON AGR.MOVTO_RENTA_ID = MR.MOVTO_RENTA_AGRUPADOR_ID
            WHERE MR.ESTATUS_MOVTO   = 'A'
              AND MR.ESTATUS_PROCESO = 'A'
              AND MR.IMPORTE > 0
              AND COALESCE(MR.FECHA_COBRO, AGR.FECHA_COBRO) IS NOT NULL
              AND (MR.FACTURA_MSP_FOLIO IS NOT NULL OR MR.MOVTO_RENTA_AGRUPADOR_ID IS NOT NULL)
              AND S.TIPO_SUSCRIPCION NOT IN ({excluidos})
        ) T
        WHERE T.RN = 1
    """

    db = FirebirdDB()
    db.connect()
    try:
        # execute_query relanza el error de SQL (execute_query_ntb_params lo
        # convertiría en (None, None) y aquí terminaría como reporte vacío).
        result, column_names = db.execute_query(sql)
    finally:
        db.close()

    if not result:
        raise RuntimeError("El ancla de servicios complementarios no devolvió filas.")

    df = pd.DataFrame(result, columns=[c.strip() for c in column_names])
    df["FECHA_COBRO"] = pd.to_datetime(df["FECHA_COBRO"], errors="coerce")
    df["TIPO_SUSCRIPCION"] = df["TIPO_SUSCRIPCION"].astype(str).str.strip()

    if not df["USUARIO_ID"].is_unique:
        raise RuntimeError("El ancla de servicios devolvió más de una fila por cliente.")

    print(f"Clientes con al menos un pago de servicios (toda la historia): {len(df):,}")
    return df


def extract_suscripciones_servicios() -> pd.DataFrame:
    """Extrae las suscripciones de servicios complementarios, filtradas por código.

    Sirve para decidir qué suscripciones son de servicios **sin depender** de los
    nombres traducidos de ``extract_suscripciones``.

    Returns:
        pd.DataFrame: ``SUSCRIPCION_ID``, ``USUARIO_ID`` y ``CODIGO_SUSCRIPCION``.

    Raises:
        RuntimeError: Si la consulta falla o no devuelve filas.
    """
    excluidos = ", ".join(f"'{c}'" for c in CODIGOS_EXCLUIDOS)
    sql = f"""
        SELECT S.SUSCRIPCION_ID, S.USUARIO_ID, S.TIPO_SUSCRIPCION AS CODIGO_SUSCRIPCION
        FROM SUSCRIPCIONES S
        WHERE S.TIPO_SUSCRIPCION NOT IN ({excluidos})
    """

    db = FirebirdDB()
    db.connect()
    try:
        result, column_names = db.execute_query(sql)
    finally:
        db.close()

    if not result:
        raise RuntimeError("No se encontraron suscripciones de servicios complementarios.")

    df = pd.DataFrame(result, columns=[c.strip() for c in column_names])
    df["CODIGO_SUSCRIPCION"] = df["CODIGO_SUSCRIPCION"].astype(str).str.strip()
    return df


def extract_relacion_modulos() -> pd.DataFrame:
    """Extrae la fecha de la primera relación de cada cliente con Módulos.

    Sirve a la regla de **historial previo**: un cliente cuya primera relación
    con Módulos es **anterior** a su primer pago de servicios no es nuevo de
    servicios. Se toma la fecha mínima de tres fuentes:

    * ``CANDADOS``: fecha de creación de cualquier candado del dueño actual, de
      cualquier estatus y ambiente (Cloud, Local, hardware, pendiente, robado,
      desechado), compra o renta. Se excluye ``USO = 'E'`` (evaluación).
    * ``MOVTOS``: fecha de cualquier movimiento de candado no cancelado a nombre
      del cliente. Cubre los candados que tuvo y hoy son de otro o de nadie. Se
      excluyen los movimientos de candados de evaluación.
    * ``SUSCRIPCIONES`` ``SI``: ``FECHA_ACTIVACION`` o, si está pendiente por
      activar, ``FECHA_INI`` (fecha del pedido); cualquier estatus, incluidas
      las de $0.

    Un estatus pendiente no cambia nada: cuenta la fecha en que el candado o la
    suscripción se **creó**, no la de su pago ni su activación.

    Basta la fecha mínima: "tuvo alguna relación antes de su primer pago de
    servicios" equivale a "su primera relación es anterior a ese pago". Una
    fecha nula se tomaría como 1900-01-01 (si el registro existe, la relación
    existe); verificado el 2026-11-19 en los respaldos del 02 y 09-nov: ningún
    candado, movimiento ni suscripción ``SI`` cae en ese respaldo.

    Returns:
        pd.DataFrame: una fila por cliente con ``USUARIO_ID``, ``FECHA_MODULOS``
        (datetime) y ``FUENTE_MODULOS`` (la fuente de esa primera fecha; si
        empatan varias, unidas con " + ").

    Raises:
        RuntimeError: Si la consulta falla o no devuelve filas. Vacía nunca es
            válida: dejaría pasar a todos como nuevos de servicios.
    """
    sql = """
        SELECT R.USUARIO_ID, R.FUENTE, MIN(R.FECHA) AS FECHA
        FROM (
            SELECT C.USUARIO_ID, 'Candado' AS FUENTE,
                   COALESCE(CAST(C.FECHA_HORA_CREACION AS DATE), DATE '1900-01-01') AS FECHA
            FROM CANDADOS C
            WHERE C.USUARIO_ID IS NOT NULL
              AND C.USO <> 'E'
            UNION ALL
            SELECT M.USUARIO_ID, 'Movimiento de candado',
                   COALESCE(CAST(M."FECHA" AS DATE), DATE '1900-01-01')
            FROM MOVTOS M
            JOIN CANDADOS C ON C.CANDADO_ID = M.CANDADO_ID
            WHERE M.USUARIO_ID IS NOT NULL
              AND M.CANCELADO = 'N'
              AND C.USO <> 'E'
            UNION ALL
            SELECT S.USUARIO_ID, 'Suscripcion de Modulos',
                   COALESCE(S.FECHA_ACTIVACION, S.FECHA_INI, DATE '1900-01-01')
            FROM SUSCRIPCIONES S
            WHERE S.TIPO_SUSCRIPCION = 'SI'
        ) R
        GROUP BY R.USUARIO_ID, R.FUENTE
    """

    db = FirebirdDB()
    db.connect()
    try:
        result, column_names = db.execute_query(sql)
    finally:
        db.close()

    if not result:
        raise RuntimeError("La relación de clientes con Módulos no devolvió filas.")

    rel = pd.DataFrame(result, columns=[c.strip() for c in column_names])
    rel["FUENTE"] = rel["FUENTE"].str.strip().replace({"Suscripcion de Modulos": "Suscripción de Módulos"})
    rel["FECHA"] = pd.to_datetime(rel["FECHA"], errors="coerce")

    primera = rel.groupby("USUARIO_ID")["FECHA"].transform("min")
    df = (
        rel[rel["FECHA"].eq(primera)]
        .groupby("USUARIO_ID")
        .agg(FECHA_MODULOS=("FECHA", "min"),
             FUENTE_MODULOS=("FUENTE", lambda x: " + ".join(sorted(x.unique()))))
        .reset_index()
    )
    print(f"Clientes con alguna relación con Módulos, sin evaluación (toda la historia): {len(df):,}")
    return df


def extract_eventos_modulos() -> pd.DataFrame:
    """Extrae los eventos fechados de las suscripciones de Módulos (``SI``).

    Sirve para calcular, **al corte**, si el cliente ya pagó Módulos o si su
    suscripción de Módulos se canceló sin pago. Se extrae toda la historia y
    el corte se aplica en :func:`_hechos_modulos_al_corte`, así una sola
    extracción sirve para varios cortes (notebook de histórico).

    Tres tipos de evento (columna ``EVENTO``):

    * ``ALTA``: la suscripción existe desde ``FECHA_ACTIVACION`` o, si está
      pendiente por activar, ``FECHA_INI``. Una suscripción que aún no existía
      al corte no cuenta.
    * ``PAGO``: la **misma regla de pago** que :func:`extract_ancla_servicios`
      (y que Módulos): ``ESTATUS_MOVTO='A'``, ``ESTATUS_PROCESO='A'``,
      ``IMPORTE > 0``, fecha de cobro propia o del agrupador y folio propio o
      agrupador. Fecha = fecha de cobro resuelta.
    * ``A``/``R``/``S``/``C``: movimientos que cambian el estado (activación,
      renovación, reactivación, cancelación), con ``ESTATUS_MOVTO='A'`` y su
      ``FECHA``. La suscripción está cancelada al corte si su **último**
      movimiento de estado hasta el corte es ``C``. No basta con "tiene una C":
      en el respaldo del 02-nov, 4,449 de las 6,348 ``SI`` activas tienen una
      cancelación previa y se reactivaron.

    Se lee de Firebird y no de Athena: en ``movsuscripciones`` el agrupador
    llega como texto ``'11820959.0'`` y el folio como ``''``, y sin
    normalizarlos se pierden los pagos cobrados por agrupador.

    Returns:
        pd.DataFrame: ``USUARIO_ID``, ``SUSCRIPCION_ID``, ``EVENTO``, ``FECHA``
        (datetime) y ``ORDEN`` (``MOVTO_RENTA_ID``; 0 en ``ALTA``) para
        desempatar eventos del mismo día.

    Raises:
        RuntimeError: Si la consulta falla o no devuelve filas.
    """
    tipos = ", ".join(f"'{t}'" for t in TIPOS_ESTADO)
    sql = f"""
        SELECT S.USUARIO_ID, S.SUSCRIPCION_ID, 'ALTA' AS EVENTO,
               COALESCE(S.FECHA_ACTIVACION, S.FECHA_INI) AS FECHA, 0 AS ORDEN
        FROM SUSCRIPCIONES S
        WHERE S.TIPO_SUSCRIPCION = 'SI'
        UNION ALL
        SELECT S.USUARIO_ID, S.SUSCRIPCION_ID, 'PAGO',
               COALESCE(MR.FECHA_COBRO, AGR.FECHA_COBRO), MR.MOVTO_RENTA_ID
        FROM MOVTOS_RENTA MR
        JOIN SUSCRIPCIONES S ON S.SUSCRIPCION_ID = MR.SUSCRIPCION_ID
        LEFT JOIN MOVTOS_RENTA AGR ON AGR.MOVTO_RENTA_ID = MR.MOVTO_RENTA_AGRUPADOR_ID
        WHERE S.TIPO_SUSCRIPCION = 'SI'
          AND MR.ESTATUS_MOVTO   = 'A'
          AND MR.ESTATUS_PROCESO = 'A'
          AND MR.IMPORTE > 0
          AND COALESCE(MR.FECHA_COBRO, AGR.FECHA_COBRO) IS NOT NULL
          AND (MR.FACTURA_MSP_FOLIO IS NOT NULL OR MR.MOVTO_RENTA_AGRUPADOR_ID IS NOT NULL)
        UNION ALL
        SELECT S.USUARIO_ID, S.SUSCRIPCION_ID, MR.TIPO, CAST(MR."FECHA" AS DATE), MR.MOVTO_RENTA_ID
        FROM MOVTOS_RENTA MR
        JOIN SUSCRIPCIONES S ON S.SUSCRIPCION_ID = MR.SUSCRIPCION_ID
        WHERE S.TIPO_SUSCRIPCION = 'SI'
          AND MR.ESTATUS_MOVTO = 'A'
          AND MR.TIPO IN ({tipos})
    """

    db = FirebirdDB()
    db.connect()
    try:
        result, column_names = db.execute_query(sql)
    finally:
        db.close()

    if not result:
        raise RuntimeError("Los eventos de suscripciones de Módulos no devolvieron filas.")

    df = pd.DataFrame(result, columns=[c.strip() for c in column_names])
    df["EVENTO"] = df["EVENTO"].astype(str).str.strip()
    df["FECHA"] = pd.to_datetime(df["FECHA"], errors="coerce")
    print(f"Eventos de suscripciones de Módulos (toda la historia): {len(df):,}")
    return df


def extract_distribuidores_filtro(
    id_distribuidor: int,
    obtener_arbol_completo: bool,
) -> Optional[Set[int]]:
    """Devuelve los distribuidores a reportar, con el mismo criterio que Módulos.

    * ``id_distribuidor`` en ``0`` o vacío: reporte global, sin filtro (``None``).
    * ``obtener_arbol_completo``: el distribuidor y toda su jerarquía, vía
      ``GET_ARBOL_DISTRIB(?, 'R', 'S')`` (igual que ``extract_clientes_nuevos_renta``).
    * En otro caso: solo ese distribuidor.

    Args:
        id_distribuidor (int): Distribuidor a consultar. ``0`` = global.
        obtener_arbol_completo (bool): Si ``True`` incluye toda la jerarquía.

    Returns:
        set[int] | None: IDs de distribuidor permitidos, o ``None`` si es global.

    Raises:
        RuntimeError: Si la consulta del árbol falla o no devuelve distribuidores.
    """
    if not id_distribuidor:
        return None
    if not obtener_arbol_completo:
        return {int(id_distribuidor)}

    sql = "SELECT DISTRIBUIDOR_ID FROM GET_ARBOL_DISTRIB(?, 'R', 'S')"
    db = FirebirdDB()
    db.connect()
    try:
        result, _ = db.execute_query_ntb_params(sql, (id_distribuidor,))
    finally:
        db.close()

    if not result:
        raise RuntimeError(f"No se pudo obtener el árbol del distribuidor {id_distribuidor}.")
    return {int(r[0]) for r in result}


# =============================================================================
# TRANSFORMACIÓN
# =============================================================================

def _filtrar_candidatos(
    ancla: pd.DataFrame,
    fecha_ini,
    fecha_fin,
    excluir_distribuidor_id: Optional[int],
    distribuidores: Optional[Set[int]],
) -> pd.DataFrame:
    """Candidatos del periodo: primer pago dentro de las fechas (inclusivas).

    La casa matriz y el filtro de distribuidor se aplican **después** del ancla:
    su historia sí cuenta para calcular el primer pago, solo se omiten del reporte.
    """
    ini = pd.Timestamp(fecha_ini)
    fin = pd.Timestamp(fecha_fin)
    mask = ancla["FECHA_COBRO"].between(ini, fin)
    if excluir_distribuidor_id:
        mask &= ancla["DISTRIBUIDOR_ID"] != excluir_distribuidor_id
    if distribuidores is not None:
        mask &= ancla["DISTRIBUIDOR_ID"].isin(distribuidores)
    return ancla[mask].copy()


def _marcar_historial_previo(candidatos: pd.DataFrame, relacion_modulos: pd.DataFrame) -> pd.DataFrame:
    """Agrega a cada candidato su primera relación con Módulos y si es previa.

    Columnas nuevas: ``FECHA_MODULOS``, ``FUENTE_MODULOS`` (vacías si nunca tuvo
    relación) y ``historial_previo`` (bool): la relación es **estrictamente
    anterior** a su primer pago de servicios (``FECHA_COBRO``). El mismo día no
    cuenta: el candado o la suscripción se creó junto con la venta del servicio
    y el cliente no tenía nada antes.
    """
    df = candidatos.merge(relacion_modulos, on="USUARIO_ID", how="left")
    df["historial_previo"] = df["FECHA_MODULOS"].lt(df["FECHA_COBRO"]).fillna(False).astype(bool)
    return df


def _clasificar_historial_previo(candidatos: pd.DataFrame, relacion_modulos: pd.DataFrame) -> pd.DataFrame:
    """Asigna ``tipo_nuevo`` según el historial previo y descarta a los clientes antiguos.

    * Sin relación con Módulos antes de su primer pago de servicios →
      ``tipo_nuevo = 'Servicios'`` (nuevo de servicios, regla 2026-11-19).
    * Con relación previa **del mismo año calendario** que su primer pago →
      ``tipo_nuevo = 'Módulos'`` (fila de tránsito, 2026-11-20). Llegó ese año
      por Módulos; el consolidado decide si es nuevo de Módulos reportado, no
      reportado o en espera.
    * Con relación previa de un año anterior → fuera: cliente antiguo de
      Módulos que compró un servicio (venta cruzada), no es nuevo de nada.

    Conserva ``FECHA_MODULOS`` y ``FUENTE_MODULOS`` para el reporte.
    """
    df = _marcar_historial_previo(candidatos, relacion_modulos)
    previo = df["historial_previo"]
    mismo_anio = df["FECHA_MODULOS"].dt.year.eq(df["FECHA_COBRO"].dt.year)
    transito = previo & mismo_anio
    antiguos = previo & ~mismo_anio
    df["tipo_nuevo"] = TIPO_SERVICIOS
    df.loc[transito, "tipo_nuevo"] = TIPO_TRANSITO
    print(
        f"Historial previo: {int((~previo).sum())} sin relación previa (Servicios) "
        f"| {int(transito.sum())} con relación del mismo año (tránsito, Módulos) "
        f"| {int(antiguos.sum())} clientes antiguos descartados"
    )
    return df[~antiguos].drop(columns=["historial_previo"])


def _hechos_modulos_al_corte(
    reporte: pd.DataFrame,
    eventos_modulos: pd.DataFrame,
    fecha_corte,
) -> pd.DataFrame:
    """Agrega los hechos de Módulos de cada cliente con fecha ≤ ``fecha_corte``.

    * ``fecha_primer_pago_modulos`` / ``pagos_modulos``: primer pago y número de
      pagos de sus suscripciones ``SI`` hasta el corte (0 si ninguno).
    * ``fecha_cancelacion_modulos``: solo si **no tiene pagos** al corte y
      **todas** sus ``SI`` que ya existían al corte están canceladas (su último
      movimiento de estado ≤ corte es ``C``). Es la fecha de la última de esas
      cancelaciones. Subregla: una suscripción de Módulos cancelada sin ningún
      pago no hace al cliente de Módulos.

    Se llena para todas las filas (``Servicios`` y tránsito): así un nuevo de
    servicios que después paga Módulos también queda registrado. Un cliente
    cuya relación es solo de tradicional (candado de compra, sin ``SI``) queda
    con 0 pagos y sin cancelación: su compra se ve en ``clientesnuevos``.
    """
    corte = pd.Timestamp(fecha_corte)
    ev = eventos_modulos[
        eventos_modulos["USUARIO_ID"].isin(reporte["USUARIO_ID"]) & eventos_modulos["FECHA"].le(corte)
    ]

    pagos = (
        ev[ev["EVENTO"].eq("PAGO")]
        .groupby("USUARIO_ID")
        .agg(fecha_primer_pago_modulos=("FECHA", "min"), pagos_modulos=("FECHA", "size"))
    )

    # Estado de cada SI al corte: último movimiento de estado (el ALTA sin
    # movimientos cuenta como "no cancelada": pendiente o recién creada).
    estado = ev[ev["EVENTO"].isin(("ALTA",) + TIPOS_ESTADO)].sort_values(
        ["USUARIO_ID", "SUSCRIPCION_ID", "FECHA", "ORDEN"], kind="mergesort")
    ultimo = estado.groupby(["USUARIO_ID", "SUSCRIPCION_ID"]).tail(1)
    por_cliente = ultimo.assign(cancelada=ultimo["EVENTO"].eq("C")).groupby("USUARIO_ID").agg(
        todas_canceladas=("cancelada", "all"), ultima_cancelacion=("FECHA", "max"))
    canceladas = por_cliente.loc[por_cliente["todas_canceladas"], "ultima_cancelacion"]

    df = reporte.merge(pagos, left_on="USUARIO_ID", right_index=True, how="left")
    df["pagos_modulos"] = df["pagos_modulos"].fillna(0).astype(int)
    sin_pago = df["pagos_modulos"].eq(0)
    # Se mapea con un dict y se convierte a fecha después. Si ningún cliente del
    # periodo tiene todas sus SI canceladas, ``canceladas`` queda vacía y
    # ``Series.map`` con una Series de fechas vacía truena ("Cannot cast
    # DatetimeArray to dtype float64"). Pasa con pocos candidatos: un mes suelto
    # del ETL mensual (octubre 2026: 8 candidatos, 0 cancelados). Con datos, el
    # resultado es el mismo que mapear la Series directamente.
    mapa_cancelacion = canceladas.to_dict()
    df["fecha_cancelacion_modulos"] = pd.to_datetime(
        df["USUARIO_ID"].map(mapa_cancelacion)).where(sin_pago)

    # La primera relación solo se reporta si ya existía al corte.
    rel_al_corte = df["FECHA_MODULOS"].le(corte)
    df["fecha_primera_relacion_modulos"] = df["FECHA_MODULOS"].where(rel_al_corte)
    df["fuente_relacion_modulos"] = df["FUENTE_MODULOS"].where(rel_al_corte)
    df["fecha_corte"] = corte
    return df


def _filtrar_re_registros(
    candidatos: pd.DataFrame,
    ancla: pd.DataFrame,
    clientes_stage: pd.DataFrame,
    con_modulos: Set,
) -> pd.DataFrame:
    """Marca los re-registros con la regla de servicios.

    Usa ``T._buscar_historial_nombre`` tal cual, pasando como "actividad" a los
    clientes que han pagado servicios alguna vez **o** que tienen alguna
    relación con Módulos sin contar evaluación (``con_modulos``: los
    ``USUARIO_ID`` de :func:`extract_relacion_modulos`). Así, la raíz de RFC
    compartida con otra cuenta con Módulos también descarta al candidato: es el
    mismo negocio con otra cuenta (caso real: KOSMOS 27130160 ↔ 854111).

    Igual que el trato de Clientes Nuevos de Módulos, la actividad de la otra
    cuenta se toma de la base completa, sin fecha: no depende del corte, así
    que la regla sigue siendo la misma corrida mes por mes o por rango.

    Luego aplica el ajuste del 9-nov-2026 para quien solo coincidió por
    **razón social**: sigue siendo nuevo salvo que

    * alguna de las otras cuentas con ese nombre haya pagado servicios (regla
      original, sin cambio), o
    * el nombre lo comparta **exactamente una** cuenta más y esa cuenta tenga
      relación con Módulos. Con tres o más cuentas con el mismo nombre suele
      ser una organización con sucursales, no un re-registro, y los Módulos de
      una sucursal no hacen re-registro a otra.

    Si además coincidió por RFC, se queda excluido (esa señal ya exige
    actividad en la otra cuenta).

    Returns:
        pd.DataFrame: ``candidatos`` con ``existe_en_hist`` y ``motivo_existe``
        ya ajustados.
    """
    con_sc = set(ancla["USUARIO_ID"])
    actividad = pd.DataFrame({"USUARIO_ID": sorted(con_sc | set(con_modulos))})
    df = T._buscar_historial_nombre(candidatos, clientes_stage, None, actividad)

    padron = clientes_stage.drop_duplicates("USUARIO_ID").set_index("USUARIO_ID")
    clave_nom = padron["CLIENTE"].map(T.normaliza_nombre)
    clave_valida = clave_nom[clave_nom != ""]
    ids_por_nombre = {k: set(v.index) for k, v in clave_valida.groupby(clave_valida)}

    def _previos_por_nombre(uid):
        otros = ids_por_nombre.get(clave_nom.get(uid, ""), set()) - {uid}
        previos = sorted(otros & con_sc)
        if not previos and len(otros) == 1 and next(iter(otros)) in con_modulos:
            previos = sorted(otros)
        return previos

    solo_nombre = df["motivo_existe"].eq("razón social repetida")
    previos = pd.Series(
        [_previos_por_nombre(u) if s else [] for u, s in zip(df["USUARIO_ID"], solo_nombre)],
        index=df.index,
    )
    recuperados = solo_nombre & previos.str.len().eq(0)
    siguen_excluidos = solo_nombre & ~recuperados

    df.loc[recuperados, "existe_en_hist"] = False
    df.loc[recuperados, "motivo_existe"] = ""
    # Solo se asigna cuando hay casos: con la máscara vacía, pandas intenta meter
    # la selección vacía en una columna float64 y falla (TypeError).
    if siguen_excluidos.any():
        df["usuario_id_previo"] = df["usuario_id_previo"].astype(object)
        df.loc[siguen_excluidos, "usuario_id_previo"] = [
            ids[0] for ids in previos[siguen_excluidos]
        ]

    print(
        f"Re-registros: {int(df['existe_en_hist'].sum())} descartados "
        f"| {int(recuperados.sum())} recuperados (razón social repetida sin servicios "
        f"ni Módulos previos en la otra cuenta)"
    )
    return df


def _servicios_frecuencia_valor(
    nuevos: pd.DataFrame,
    suscr_sc: pd.DataFrame,
    movtos_renta_stage: pd.DataFrame,
    fecha_ini,
    fecha_fin,
) -> pd.DataFrame:
    """Agrega ``listado_servicios``, ``suscripciones_servicios``, ``frecuencia`` y ``valor_real``.

    * **listado_servicios**: servicios distintos del cliente, de todas sus
      suscripciones de servicios sin importar el estatus.
    * **frecuencia**: misma regla que ``clientes_nuevos_enriquecido``. Si tiene
      suscripciones activas, solo esas; si no, todas.
    * **valor_real**: misma regla que ``clientes_nuevos_enriquecido``. Suma los
      cobros **conciliados** de servicios dentro del periodo, con la fecha
      resuelta por el agrupador, ÷ 1.16. Como ``suscr_sc`` ya excluye ``AG``
      por código, el agrupador nunca se suma.
    """
    ids = set(nuevos["USUARIO_ID"])
    sc_cli = suscr_sc[suscr_sc["USUARIO_ID"].isin(ids)].copy()
    sc_cli["FRECUENCIA"] = sc_cli["FRECUENCIA"].astype(str).str.strip()

    # Separador " / " y no ", ": el reporte se lee en Athena con el mismo lector que
    # clientesnuevos (LazySimpleSerDe, tabla creada por el crawler), que no respeta
    # comillas; una coma dentro del campo recorrería las columnas. Tampoco "|" ni ";",
    # que el crawler evalúa como posibles delimitadores.
    servicios = (
        sc_cli.groupby("USUARIO_ID")
        .agg(listado_servicios=("TIPO_SUSCRIPCION", lambda x: " / ".join(sorted(x.dropna().unique()))),
             suscripciones_servicios=("SUSCRIPCION_ID", "nunique"))
        .reset_index()
    )

    # --- frecuencia ---
    tiene_activa = sc_cli.groupby("USUARIO_ID")["ESTATUS_SUSCRIPCION"].transform(
        lambda x: (x == "Activa").any())
    base_frec = sc_cli[(tiene_activa & (sc_cli["ESTATUS_SUSCRIPCION"] == "Activa")) | (~tiene_activa)]
    frecuencia = (
        base_frec.groupby("USUARIO_ID")["FRECUENCIA"]
        .agg(lambda x: " ".join(sorted(x.unique())))
        .reset_index(name="frecuencia")
    )

    # --- valor real ---
    mov = movtos_renta_stage.copy()
    mov["FECHA_COBRO"] = pd.to_datetime(mov["FECHA_COBRO"], errors="coerce")
    mov["IMPORTE"] = pd.to_numeric(mov["IMPORTE"], errors="coerce").fillna(0.0)
    fecha_agr = mov.drop_duplicates("MOVTO_RENTA_ID").set_index("MOVTO_RENTA_ID")["FECHA_COBRO"]
    mov["FECHA_COBRO_EFECTIVA"] = mov["FECHA_COBRO"].fillna(mov["MOVTO_RENTA_AGRUPADOR_ID"].map(fecha_agr))

    mask = (
        mov["ESTATUS_CONCILIACION"].str.lower().eq("conciliado")
        & mov["FECHA_COBRO_EFECTIVA"].ge(pd.Timestamp(fecha_ini))
        & mov["FECHA_COBRO_EFECTIVA"].lt(pd.Timestamp(fecha_fin) + pd.Timedelta(days=1))
        & mov["SUSCRIPCION_ID"].isin(sc_cli["SUSCRIPCION_ID"])
    )
    sus_usuario = sc_cli[["SUSCRIPCION_ID", "USUARIO_ID"]].drop_duplicates("SUSCRIPCION_ID")
    valor = (
        mov.loc[mask, ["SUSCRIPCION_ID", "IMPORTE"]]
        .merge(sus_usuario, on="SUSCRIPCION_ID")
        .groupby("USUARIO_ID", as_index=False)["IMPORTE"].sum()
    )
    valor["valor_real"] = (valor["IMPORTE"] / 1.16).round(2)

    df = (
        nuevos.merge(servicios, on="USUARIO_ID", how="left")
        .merge(frecuencia, on="USUARIO_ID", how="left")
        .merge(valor[["USUARIO_ID", "valor_real"]], on="USUARIO_ID", how="left")
    )
    df["frecuencia"] = df["frecuencia"].fillna("Sin frecuencia")
    df["valor_real"] = df["valor_real"].fillna(0).round(2)
    df["suscripciones_servicios"] = df["suscripciones_servicios"].fillna(0).astype(int)
    return df


def transform_clientes_nuevos_servicios(
    ancla: pd.DataFrame,
    suscripciones_servicios: pd.DataFrame,
    clientes_stage: pd.DataFrame,
    suscripciones_stage: pd.DataFrame,
    movtos_renta_stage: pd.DataFrame,
    partners_stage: pd.DataFrame,
    fecha_ini,
    fecha_fin,
    relacion_modulos: pd.DataFrame,
    eventos_modulos: pd.DataFrame,
    excluir_distribuidor_id: Optional[int] = 7476,
    distribuidores: Optional[Set[int]] = None,
    fecha_corte_hechos=None,
) -> pd.DataFrame:
    """Construye el reporte de Clientes Nuevos de Servicios Complementarios.

    Pasos:

    1. Candidatos: primer pago de servicios dentro del periodo, sin casa matriz
       y, si aplica, solo de los distribuidores indicados.
    2. Historial previo: sin relación con Módulos (sin contar evaluación)
       estrictamente antes de su primer pago → ``tipo_nuevo='Servicios'``; con
       relación previa del mismo año → fila de tránsito
       (``tipo_nuevo='Módulos'``); de un año anterior → fuera.
    3. Filtro de re-registros con la regla de servicios (incluye otra cuenta
       del mismo negocio con Módulos), a ambos tipos de fila.
    4. Datos del cliente y del partner (``T._enriquecer_info_cliente``).
    5. Servicios contratados, frecuencia y valor real.
    6. Hechos de Módulos al corte (``fecha_corte_hechos``; por defecto ``fecha_fin``).
    7. Columnas finales del reporte, una fila por cliente.

    Args:
        ancla (pd.DataFrame): Salida de :func:`extract_ancla_servicios`.
        suscripciones_servicios (pd.DataFrame): Salida de
            :func:`extract_suscripciones_servicios` (filtro por código).
        relacion_modulos (pd.DataFrame): Salida de
            :func:`extract_relacion_modulos`. Obligatorio, sin default: correr
            sin él dejaría pasar a todos como nuevos de servicios.
        eventos_modulos (pd.DataFrame): Salida de
            :func:`extract_eventos_modulos`. Obligatorio, sin default.
        clientes_stage (pd.DataFrame): Stage de clientes.
        suscripciones_stage (pd.DataFrame): Stage de suscripciones (nombres,
            estatus y frecuencia; no se usa para decidir qué es servicio).
        movtos_renta_stage (pd.DataFrame): Stage de movimientos de renta.
        partners_stage (pd.DataFrame): Stage de partners.
        fecha_ini: Inicio del periodo (inclusive).
        fecha_fin: Fin del periodo (inclusive).
        excluir_distribuidor_id (int | None): Distribuidor a omitir del reporte
            (casa matriz, ``7476`` por defecto).
        distribuidores (set[int] | None): Salida de
            :func:`extract_distribuidores_filtro`. ``None`` = global.
        fecha_corte_hechos: Fecha a la que se calculan los hechos de Módulos
            (relación, pagos, cancelación) y que va en ``fecha_corte``. ``None``
            (el ETL mensual) = ``fecha_fin``. La **carga inicial** del histórico
            pasa la fecha del respaldo (acordado 2026-11-24): un cliente que pagó
            Módulos después de su mes y que las reglas de Módulos anteriores a
            septiembre no reportaron nunca entra a ``clientesnuevos``, así que con
            el corte de su mes quedaría para siempre "en espera" (7 casos ene–oct,
            p. ej. FEMCO Río: servicio en abril, Módulos pagado el 27-may). No
            cambia quién es nuevo ni ``valor_real``. Debe ser ≥ ``fecha_fin``.

    Returns:
        pd.DataFrame: Columnas de ``COLUMNAS_REPORTE``. Vacío (con esas columnas)
        si no hay clientes nuevos en el periodo.
    """
    print("Transformando Clientes Nuevos de Servicios Complementarios...")

    # 1. Candidatos del periodo
    candidatos = _filtrar_candidatos(ancla, fecha_ini, fecha_fin, excluir_distribuidor_id, distribuidores)
    print(f"Candidatos (primer pago de servicios en el periodo): {len(candidatos):,}")
    if candidatos.empty:
        return pd.DataFrame(columns=COLUMNAS_REPORTE)

    # 2. Historial previo: Servicios, tránsito (Módulos del mismo año) o fuera
    candidatos = _clasificar_historial_previo(candidatos, relacion_modulos)
    if candidatos.empty:
        return pd.DataFrame(columns=COLUMNAS_REPORTE)

    # 3. Re-registros
    con_modulos = set(relacion_modulos["USUARIO_ID"])
    candidatos = _filtrar_re_registros(candidatos, ancla, clientes_stage, con_modulos)
    nuevos = candidatos[~candidatos["existe_en_hist"]].copy()
    if nuevos.empty:
        return pd.DataFrame(columns=COLUMNAS_REPORTE)

    # 4. Cliente y partner
    nuevos = T._enriquecer_info_cliente(nuevos, clientes_stage, partners_stage)

    # 5. Servicios, frecuencia y valor. Qué suscripción es de servicios lo decide
    #    el filtro por código; del stage solo se toman nombre, estatus y frecuencia.
    suscr_sc = suscripciones_stage[
        suscripciones_stage["SUSCRIPCION_ID"].isin(suscripciones_servicios["SUSCRIPCION_ID"])
    ]
    nuevos = _servicios_frecuencia_valor(nuevos, suscr_sc, movtos_renta_stage, fecha_ini, fecha_fin)

    # 6. Hechos de Módulos al corte (fin del periodo, salvo la carga inicial del histórico)
    corte_hechos = fecha_fin if fecha_corte_hechos is None else fecha_corte_hechos
    if pd.Timestamp(corte_hechos) < pd.Timestamp(fecha_fin):
        raise ValueError("fecha_corte_hechos no puede ser anterior a fecha_fin.")
    nuevos = _hechos_modulos_al_corte(nuevos, eventos_modulos, corte_hechos)

    # 7. Reporte
    reporte = (
        nuevos.rename(columns={
            "USUARIO_ID": "usuario_id", "FECHA_COBRO": "fecha_nuevo_sc", "CLIENTE": "cliente",
            "RAMO": "ramo", "GIRO": "giro", "CIUDAD": "ciudad", "DISTRIBUIDOR_ID": "distribuidor_id",
            "PARTNER": "partner", "REGIONAL": "regional",
        })
        .reindex(columns=COLUMNAS_REPORTE)
        .sort_values(["fecha_nuevo_sc", "usuario_id"], kind="mergesort")
        .reset_index(drop=True)
    )
    for col in ("fecha_nuevo_sc", "fecha_primera_relacion_modulos", "fecha_primer_pago_modulos",
                "fecha_cancelacion_modulos", "fecha_corte"):
        reporte[col] = pd.to_datetime(reporte[col]).dt.date
    reporte["distribuidor_id"] = reporte["distribuidor_id"].astype("Int64")

    if not reporte["usuario_id"].is_unique:
        raise RuntimeError("El reporte de servicios tiene más de una fila por cliente.")

    es_sc = reporte["tipo_nuevo"].eq(TIPO_SERVICIOS)
    print(
        f"Clientes nuevos de servicios: {int(es_sc.sum()):,} "
        f"| valor real: ${reporte.loc[es_sc, 'valor_real'].sum():,.2f} "
        f"| filas de tránsito (Módulos): {int((~es_sc).sum()):,}"
    )
    return reporte
