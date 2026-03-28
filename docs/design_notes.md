# Design Notes — ETL Pipeline de Órdenes

## 1. Stack y justificación

Se eligió **pandas + DuckDB** sobre PySpark porque el volumen de datos es local y acotado. PySpark introduce overhead de JVM y configuración de cluster innecesario para este contexto. DuckDB ofrece SQL analítico sobre Parquet de forma nativa, es embebido (sin servidor), y su sintaxis es compatible con Redshift, lo que facilita la migración futura.

## 2. Particionado

Los archivos curated se escriben en:
```
output/curated/orders/created_date=YYYY-MM-DD/part-0.parquet
```
El particionado por `created_date` responde a dos razones: (1) las queries más frecuentes filtran por rango de fechas, lo que permite *partition pruning* tanto en DuckDB como en Redshift; (2) es el formato esperado por el comando `COPY` de Redshift con `hive_partitioning=true`.

## 3. Idempotencia

Antes de escribir cada partición, el job elimina el directorio existente para esa fecha (`shutil.rmtree`) y lo recrea. Ejecutar el pipeline N veces sobre los mismos datos produce exactamente el mismo resultado en disco. En Redshift, la idempotencia se garantiza con el patrón `DELETE + INSERT` en staging (ver `redshift-ddl.sql`, Q1).

## 4. Incrementalidad

El job acepta `--since YYYY-MM-DD`. Cuando se pasa este parámetro, `filter_since()` descarta todas las órdenes con `created_at` anterior al corte antes de escribir a curated. En producción este valor se leería de una tabla de control o de un parámetro del orquestador (Airflow, Step Functions).

## 5. Manejo de registros malformados

| Caso | Comportamiento |
|---|---|
| `created_at` nulo | Se descarta y se loguea como ERROR |
| `items` vacío o ausente | Se acepta; `items_count=0`, `items_total=0.0`, se loguea WARNING |
| `items[].price` ausente | Se imputa `0.0`, se loguea WARNING |
| `metadata` nula | Se trata como dict vacío; `promo` y `source` quedan `None` |
| `order_id` duplicado | Se mantiene el registro más reciente por `created_at` |

## 6. Carga a Redshift (COPY)

```sql
COPY fact_order_staging
FROM 's3://bucket/curated/orders/'
IAM_ROLE 'arn:aws:iam::123456789:role/RedshiftS3Role'
FORMAT AS PARQUET
SERIALIZETOJSON
```
El particionado Hive es reconocido automáticamente. Tras el COPY se ejecuta el patrón DELETE + INSERT descrito en Q1 del DDL.

## 7. Observabilidad y monitorización en producción

**Logs estructurados:** cada fase (EXTRACT / TRANSFORM / LOAD) emite logs con nivel, timestamp y métricas clave (`rows_received`, `rows_discarded`, `rows_written`, `elapsed_seconds`). En producción se enviarían a CloudWatch Logs o Datadog.

**Métricas mínimas a capturar:**
- `etl.rows_received` — total recibido de la API
- `etl.rows_discarded` — registros inválidos descartados
- `etl.rows_written` — filas escritas a curated
- `etl.duration_seconds` — duración total del job
- `etl.duplicates_removed` — dupes eliminados en dedupe

**Alertas recomendadas:**
- `rows_written == 0` → alerta crítica (posible fallo silencioso de la API)
- `rows_discarded / rows_received > 0.05` → alerta warning (degradación de calidad de datos)
- `duration_seconds > umbral_p95` → alerta de rendimiento
- Fallo del job (exit code != 0) → alerta inmediata con reintento automático

**Recuperación:** el job es idempotente e incremental, por lo que ante un fallo basta con relanzarlo con el mismo `--since`. No requiere lógica de compensación.

## 8. Trade-offs asumidos

- Se usa SCD Tipo 1 en dimensiones (sobreescritura). Si se necesitara historial de precios en `dim_product`, se migraría a SCD Tipo 2 con columnas `valid_from` / `valid_to`.
- La granularidad de `fact_order` es a nivel cabecera. Una tabla `fact_order_line` (por SKU) permitiría análisis de producto más detallados a costa de mayor volumen.
- No se implementó MSSQL como fuente (opcional según el enunciado); la fuente SQL se simula con CSV locales con el mismo esquema.