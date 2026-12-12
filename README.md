# MSP ETL Corporate SAM App

Pipeline ETL que extrae datos del sistema **Microsip** (base de datos Firebird), aplica transformaciones de limpieza y enriquecimiento, y los carga en **Amazon S3** como archivos CSV comprimidos (`.csv.gz`). La infraestructura AWS (Glue Database, Crawler y tablas externas) se gestiona como código mediante **AWS SAM**.

---

## Tabla de contenido

- [Arquitectura](#arquitectura)
- [Estructura del proyecto](#estructura-del-proyecto)
- [Datasets disponibles](#datasets-disponibles)
- [Requisitos previos](#requisitos-previos)
- [Instalación](#instalación)
- [Configuración](#configuración)
- [Uso](#uso)
- [Infraestructura AWS (SAM)](#infraestructura-aws-sam)
- [Flujo de datos](#flujo-de-datos)
- [Consideraciones de seguridad](#consideraciones-de-seguridad)
- [Autor](#autor)

---

## Arquitectura

```
Firebird DB (Microsip)
        │
        ▼
  [extracts.py]          ← 14 consultas SQL → DataFrames de pandas
        │
        ▼
[transformations.py]     ← Limpieza, normalización y enriquecimiento
        │
        ▼
    [load.py]            ← Serialización CSV.GZ en memoria
        │
   ┌────┴────┐
   ▼         ▼
Amazon S3   Disco local
(CSV.GZ)    (CSV.GZ)
   │
   ▼
AWS Glue Crawler
   │
   ▼
Glue Data Catalog (13 tablas externas)
   │
   ▼
Amazon Athena (consultas SQL)
```

### Estructura de rutas en S3

```
s3://<bucket>/
└── raw/
    ├── Clientes/Clientes.csv.gz
    ├── Candados/Candados.csv.gz
    ├── MovSuscripciones/MovSuscripciones.csv.gz
    ├── ...
    ├── ClientesNuevosServicios/
    │   └── year=2026/
    │       └── month=01/ClientesNuevosServicios.csv.gz
    └── desempeno_mercado/
        └── year=2025/
            └── month=01/desempeno.csv.gz
```

---

## Estructura del proyecto

```
msp-etl-corporate-sam-app/
├── template.yaml          # Plantilla AWS SAM (IaC): Glue DB, Crawler, tablas
├── samconfig.toml         # Parámetros de despliegue SAM
├── requirements.txt       # Dependencias Python
├── .gitignore
└── src/
    ├── main.py            # Orquestador ETL (punto de entrada CLI)
    ├── config.py          # Configuración global (credenciales y parámetros AWS)
    ├── database.py        # Clase de conexión y consultas a Firebird
    ├── extracts.py        # 14 funciones de extracción SQL → DataFrame
    ├── transformations.py # 14 funciones de transformación + clases de análisis
    ├── load.py            # Carga a S3 / disco local como CSV.GZ
    ├── clientes_nuevos_servicios.py # Extract y transform de Clientes Nuevos de Servicios Complementarios
    └── situacional.py     # Script de análisis situacional periódico
```

---

## Datasets disponibles

| Nombre | Descripción |
|---|---|
| `Clientes` | Maestro de clientes con datos demográficos, giro y regional |
| `Modulos` | Catálogo de módulos/sistemas Microsip |
| `Candados` | Licencias activas de renta y propiedad |
| `ValorModulo` | Precio por módulo, usuario y tipo de licencia |
| `Partners` | Distribuidores con ciudad, estado y regional |
| `Consultores` | Consultores (Titulares y Consultores) por Partner |
| `Suscripciones` | Suscripciones activas con forma de pago y frecuencia |
| `MovSuscripciones` | Movimientos de renta (activación, renovación, cancelación, etc.) |
| `Pedidos` | Pedidos de sistemas con estatus |
| `PedidosDetalle` | Detalle de transacciones dentro de un pedido |
| `Cancelaciones` | Historial de cancelaciones con antigüedad y motivo |
| `ModulosSuscripciones` | Módulos contratados por movimiento de renta |
| `DetalleClienteSuscripciones` | KPIs de actividad (activaciones, renovaciones, tipo de usuario) |
| `MovCandados` | Movimientos físicos y remotos de candados |
| `DesempenoMercadoNuevo` | Indicadores mensuales de mercado nuevo por Partner (**particionado**) |
| `ClientesNuevosServicios` | Clientes nuevos de servicios complementarios (Microsip Go, Microsip Server, SICS, Facturador en Línea, Integración bancaria): primer pago de un servicio en toda su historia (**particionado**, solo con `--datasets`) |

---

## Requisitos previos

| Requisito | Versión mínima |
|---|---|
| Python | 3.10+ |
| AWS CLI | 2.x (configurado con credenciales) |
| AWS SAM CLI | 1.x |
| Acceso a Firebird | 2.5 / 3.x |

### Dependencias Python

```txt
firebirdsql
pandas
boto3
aws-sam-cli
pytest
```

---

## Instalación

```bash
# 1. Clonar el repositorio
git clone <url-del-repositorio>
cd msp-etl-corporate-sam-app

# 2. Crear y activar entorno virtual
python -m venv .venv
source .venv/bin/activate        # Linux/macOS
.venv\Scripts\activate           # Windows

# 3. Instalar dependencias
pip install -r requirements.txt
```

---

## Configuración

### Variables de entorno

Antes de ejecutar el pipeline, configura las siguientes variables de entorno o actualiza directamente `src/config.py`:

| Variable | Descripción | Valor por defecto |
|---|---|---|
| `AWS_REGION` | Región AWS destino | `us-west-2` |
| `GLUE_CRAWLER_NAME` | Nombre del Glue Crawler | `infra-dev-analitica-raw-crawler` |
| `S3_BUCKET` | Bucket S3 de destino | `appco-data-raw-bucket-prod` |

> **Importante:** Los parámetros de conexión a Firebird (`FIREBIRD_HOST`, `FIREBIRD_DATABASE`, `FIREBIRD_USER`, `FIREBIRD_PASSWORD`) están en `src/config.py`. En producción se recomienda moverlos a **AWS Secrets Manager** o variables de entorno para no exponer credenciales en el repositorio. Ver [Consideraciones de seguridad](#consideraciones-de-seguridad).

### Credenciales AWS

Configura las credenciales AWS mediante el CLI estándar o variables de entorno:

```bash
aws configure
# o
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
export AWS_DEFAULT_REGION=us-west-2
```

---

## Uso

Todos los comandos se ejecutan desde el directorio `src/`.

### Procesar todos los datasets base

```bash
python main.py
```

### Procesar datasets específicos

```bash
python main.py --datasets "Clientes,Candados,MovSuscripciones"
```

### Generar Desempeño de Mercado Nuevo (histórico a S3)

```bash
python main.py \
    --datasets "DesempenoMercadoNuevo" \
    --dmn-start 2022-01-01 \
    --dmn-end 2025-12-31 \
    --dmn-output s3 \
    --dmn-bucket appco-data-raw-bucket-prod \
    --dmn-prefix raw/desempeno_mercado \
    --dmn-regional
```

### Generación incremental (omitir meses ya procesados)

```bash
python main.py \
    --datasets "DesempenoMercadoNuevo" \
    --dmn-start 2025-01-01 \
    --dmn-end 2025-12-31 \
    --dmn-output s3 \
    --dmn-bucket appco-data-raw-bucket-prod \
    --dmn-prefix raw/desempeno_mercado \
    --dmn-skip-existing
```

### Guardar en disco local

```bash
python main.py \
    --datasets "DesempenoMercadoNuevo" \
    --dmn-start 2025-01-01 \
    --dmn-end 2025-12-31 \
    --dmn-output local \
    --dmn-local-dir src/loads_local/DesempenoMercadoNuevo
```

### Simulación sin escribir (dry-run)

```bash
python main.py --datasets "DesempenoMercadoNuevo" \
    --dmn-start 2025-01-01 --dmn-end 2025-12-31 --dmn-dry-run
```

### Clientes Nuevos de Servicios Complementarios

Métrica independiente de Clientes Nuevos de Módulos: no lo modifica ni se mezcla con él. Solo corre si se pide
con `--datasets`. Las reglas están en `REGLAS_Clientes_Nuevos_Servicios.md`.

```bash
# Un mes a S3 (proceso mensual)
python main.py --datasets "ClientesNuevosServicios" \
    --cns-start 2026-11-01 --cns-end 2026-11-30 \
    --cns-output s3 --cns-bucket appco-data-raw-bucket-prod

# Local (por defecto), para revisar antes de subir
python main.py --datasets "ClientesNuevosServicios" \
    --cns-start 2026-11-01 --cns-end 2026-11-30
```

- Escribe una partición por mes de `fecha_nuevo_sc` en `raw/ClientesNuevosServicios/year=AAAA/month=MM/ClientesNuevosServicios.csv.gz`.
- **Corre un mes a la vez.** `valor_real` suma los cobros conciliados de servicios de **todo el rango** de la corrida.
  Con un rango de varios meses, cada partición acumularía los cobros de todo el rango.
- Después de subir, corre el Glue Crawler para que registre la partición nueva. El crawler registra las
  particiones nuevas, pero **no cambia las columnas** de la tabla (`UpdateBehavior=LOG`: solo anota el cambio
  en el log). Si cambian las columnas, sigue el procedimiento de §12 de `REGLAS_Clientes_Nuevos_Servicios.md`.
- `listado_servicios` va separado por `" / "`, nunca por coma: el crawler lee los CSV sin respetar comillas.

### Iniciar el Glue Crawler al finalizar

> ⚠️ Sin `--datasets`, `main.py` corre y sube primero los 14 datasets base. Para solo arrancar el crawler usa la
> consola de Glue o `aws glue start-crawler --name infra-dev-analitica-raw-crawler --region us-west-2`.

```bash
python main.py --datasets "Clientes,Candados" --start-crawler
```

### Análisis situacional (script independiente)

```bash
python situacional.py
```

### Referencia completa de argumentos

```
python main.py --help
```

| Argumento | Descripción |
|---|---|
| `--datasets`, `-d` | Datasets a procesar, separados por coma |
| `--start-crawler` | Inicia el Glue Crawler al terminar |
| `--crawler-name` | Nombre del Glue Crawler (opcional) |
| `--dmn-start` | Fecha de inicio para DesempenoMercadoNuevo (`YYYY-MM-DD`) |
| `--dmn-end` | Fecha de fin para DesempenoMercadoNuevo (`YYYY-MM-DD`) |
| `--dmn-output` | Destino: `s3` o `local` (por defecto: `s3`) |
| `--dmn-bucket` | Bucket S3 destino (requiere `--dmn-output s3`) |
| `--dmn-prefix` | Prefijo S3 (requiere `--dmn-output s3`) |
| `--dmn-local-dir` | Directorio local base (requiere `--dmn-output local`) |
| `--dmn-regional` | Calcula la columna `Zona` |
| `--dmn-skip-existing` | Omite particiones ya existentes |
| `--dmn-dry-run` | Simula sin escribir ningún archivo |
| `--cns-start` | Fecha de inicio para ClientesNuevosServicios (`YYYY-MM-DD`, inclusive) |
| `--cns-end` | Fecha de fin para ClientesNuevosServicios (`YYYY-MM-DD`, inclusive) |
| `--cns-distribuidor` | ID del distribuidor (`0` = global, por defecto) |
| `--cns-arbol-completo` | Incluye toda la jerarquía del distribuidor |
| `--cns-excluir-distribuidor` | Distribuidor a excluir del reporte (por defecto: `7476`, casa matriz) |
| `--cns-output` | Destino: `s3` o `local` (por defecto: `local`) |
| `--cns-bucket` | Bucket S3 destino (requiere `--cns-output s3`) |
| `--cns-prefix` | Prefijo S3 (por defecto: `raw/ClientesNuevosServicios`) |
| `--cns-local-dir` | Directorio local base (por defecto: `loads_local/ClientesNuevosServicios`) |

---

## Infraestructura AWS (SAM)

La infraestructura se define en `template.yaml` y gestiona los siguientes recursos:

| Recurso | Tipo AWS | Descripción |
|---|---|---|
| `GlueRawDatabase` | `AWS::Glue::Database` | Base de datos en Glue Data Catalog |
| `GlueCrawlerRole` | `AWS::IAM::Role` | Rol IAM con permisos de lectura en S3 y escritura en Glue |
| `GlueRawCrawler` | `AWS::Glue::Crawler` | Crawler que recorre `s3://<bucket>/raw/` y actualiza el catálogo |
| Tablas Glue (×13) | `AWS::Glue::Table` | Tablas externas CSV.GZ con esquemas explícitos |

### Despliegue

```bash
# Primer despliegue (interactivo)
sam build
sam deploy --guided

# Despliegues posteriores (usa samconfig.toml)
sam build && sam deploy
```

### Parámetros del stack

| Parámetro SAM | Descripción | Valor por defecto |
|---|---|---|
| `RawBucketName` | Nombre del bucket S3 de datos | `appco-data-raw-bucket-prod` |

Los parámetros de despliegue están en `samconfig.toml`:

```toml
stack_name   = "infra-dev-analitica"
region       = "us-west-2"
capabilities = "CAPABILITY_IAM CAPABILITY_NAMED_IAM"
```

---

## Flujo de datos

```
1. EXTRACCIÓN
   src/extracts.py
   └── FirebirdDB.connect()
   └── Ejecuta SQL (JOINs, CTEs recursivas, UNION ALL)
   └── Devuelve pandas.DataFrame

2. TRANSFORMACIÓN
   src/transformations.py
   ├── Limpieza de texto (comas, comillas, NBSP, caracteres especiales)
   ├── Normalización de fechas (timestamp → date)
   ├── Corrección de valores inválidos (9999-12-24, 0001-01-01)
   ├── Enriquecimiento (PAIS=MX, REGIONAL, ESTADO normalizado)
   ├── Derivados de calendario (año, mes, trimestre, semestre)
   └── Clasificación (antigüedad_cancelacion, tipo_usuario, uso_candado)

3. CARGA
   src/load.py
   ├── DataFrame → CSV en memoria (UTF-8)
   ├── CSV → gzip en memoria (sin archivos temporales)
   └── S3.put_object() o escritura en disco local

4. CATÁLOGO
   AWS Glue Crawler
   └── Lee s3://<bucket>/raw/
   └── Actualiza tablas en Glue Data Catalog

5. CONSULTA
   Amazon Athena
   └── SELECT * FROM <tabla> WHERE ...
```

---

## Consideraciones de seguridad

> Antes de subir este repositorio a GitHub, revisa los siguientes puntos:

1. **Credenciales Firebird en código**: `src/config.py` contiene usuario y contraseña hardcodeados. Se recomienda:
   - Usar **AWS Secrets Manager** y leer el secreto al inicio de la ejecución.
   - O definir las variables como variables de entorno y leerlas con `os.environ.get()`.

2. **Archivo `.env`**: No subir archivos `.env` con credenciales. Está incluido en `.gitignore`.

3. **Datos locales**: La carpeta `src/loads_local/` contiene archivos CSV con datos de negocio. Está excluida del repositorio mediante `.gitignore`.

4. **Permisos IAM**: El rol `GlueCrawlerRole` tiene permisos de solo lectura (`s3:GetObject`, `s3:ListBucket`) sobre el prefijo `raw/`. No otorga permisos de escritura en S3.

5. **Entorno virtual**: La carpeta `.venv/` está excluida del repositorio.

---

## Autor

**Josué Alejandro Ruiz Chimal**
Fecha de creación: 2024-09-03
Versión: 1.2.0
