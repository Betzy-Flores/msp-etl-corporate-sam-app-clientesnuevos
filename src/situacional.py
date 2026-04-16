"""
Script de análisis situacional del pipeline ETL MicroSIP.

Ejecuta un proceso ETL completo sobre los datasets base y genera dos
análisis de inteligencia de negocio:

1. **Análisis situacional de clientes**: tabla consolidada de KPIs por cliente
   (módulos activos, suscripciones, movimientos de renta, partners y consultores).
2. **Análisis del canal y clientes activos**: indicadores de desempeño del canal
   de distribución con métricas de activos por distribuidor.

Este script está diseñado para ejecutarse periódicamente (recomendado cada
5 días) desde un programador de tareas (cron, AWS EventBridge, etc.).

Uso::

    python situacional.py

Autor: Josué Alejandro Ruiz Chimal
Fecha de creación: 2024-09-03
Versión: 1.0.0
"""

from config import Config
from database import FirebirdDB
import transformations
import extracts
import load


def main() -> None:
    """Orquesta el proceso ETL situacional completo.

    Extrae y transforma los 8 datasets base requeridos para el análisis
    situacional y luego invoca las funciones de análisis de
    :mod:`transformations`:

    - :func:`transformations.tabla_analisis_situacional`: genera la tabla
      consolidada de KPIs por cliente.
    - :func:`transformations.analisis_canal_y_clientes_activos`: genera los
      indicadores de desempeño del canal de distribución.

    Datasets procesados (en orden):

    1. Clientes
    2. Módulos
    3. Candados
    4. Valor de Módulo
    5. Partners
    6. Consultores
    7. Suscripciones
    8. Movimientos de Suscripciones
    """
    # --- Clientes ---
    print("Iniciando proceso E.T.L de datos de clientes...")
    clientes_raw = extracts.extract_clientes_msp()
    clientes_stage = transformations.transform_clientes_msp(clientes_raw)
    print("Proceso E.T.L de clientes finalizado correctamente!")

    # --- Módulos ---
    print("Iniciando proceso E.T.L de datos de módulos ...")
    modulos_raw = extracts.extract_modulos_msp()
    modulos_stage = transformations.transform_modulos_msp(modulos_raw)
    print("Proceso E.T.L de módulos finalizado correctamente!")

    # --- Candados ---
    print("Iniciando proceso E.T.L de datos de candados ...")
    candados_raw = extracts.extract_candados_msp()
    candados_stage = transformations.transform_candados_msp(candados_raw)
    print("Proceso E.T.L de candados finalizado correctamente!")

    # --- Valor de Módulo ---
    print("Iniciando proceso E.T.L sobre valores de módulo ...")
    valor_mod_raw = extracts.extract_valor_modulo_msp()
    valor_mod_stage = transformations.transform_valor_mod_msp(valor_mod_raw)
    print("Proceso E.T.L sobre valores de módulo finalizado correctamente!")

    # --- Partners ---
    print("Iniciando proceso E.T.L a partners ...")
    partners_raw = extracts.extract_partners()
    partners_stage = transformations.transform_partners_msp(partners_raw)
    print("Proceso E.T.L a partners finalizado correctamente!")

    # --- Consultores ---
    print("Iniciando proceso E.T.L a consultores ...")
    consultores_raw = extracts.extract_consultores()
    consultores_stage = transformations.transform_consultores_msp(consultores_raw)
    print("Proceso E.T.L a consultores finalizado correctamente!")

    # --- Suscripciones ---
    print("Iniciando proceso E.T.L a suscripciones ...")
    suscripciones_raw = extracts.extract_suscripciones()
    suscripciones_stage = transformations.transform_suscripciones_msp(suscripciones_raw)
    print("Proceso E.T.L a suscripciones finalizado correctamente!")

    # --- Movimientos de Suscripciones ---
    print("Iniciando proceso E.T.L a movimientos de suscripciones ...")
    movs_suscripciones_raw = extracts.extract_mov_suscripciones()
    movs_suscripciones_stage = transformations.transform_movs_suscripciones_msp(movs_suscripciones_raw)
    print("Proceso E.T.L a movimientos de suscripciones finalizado correctamente!")

    # --- Análisis situacional de clientes ---
    print("Iniciando proceso E.T.L situacional de clientes ...")
    transformations.tabla_analisis_situacional(
        clientes_stage, candados_stage, suscripciones_stage,
        movs_suscripciones_stage, partners_stage, consultores_stage,
        modulos_stage, valor_mod_stage
    )
    print("Proceso E.T.L situacional de clientes finalizado correctamente!")

    # --- Análisis del canal y clientes activos ---
    print("Iniciando proceso E.T.L situacional del canal ...")
    transformations.analisis_canal_y_clientes_activos(
        candados_stage, partners_stage, valor_mod_stage,
        consultores_stage, suscripciones_stage, movs_suscripciones_stage,
        clientes_stage
    )
    print("Proceso E.T.L situacional del canal finalizado correctamente!")


if __name__ == "__main__":
    main()
