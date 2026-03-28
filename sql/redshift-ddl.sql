-- =============================================================================
-- redshift-ddl.sql
-- Modelado dimensional para el pipeline de órdenes.
-- Compatible con Amazon Redshift y DuckDB.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. dim_user
-- -----------------------------------------------------------------------------
-- SCD Tipo 1: se sobreescribe el registro ante cambios (no se mantiene historial).
-- Clave de distribución: user_id — se usa como FK en fact_order, conviene
-- colocarla en la misma slice que la fact para evitar redistribución en joins.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_user (
    user_key      BIGINT        IDENTITY(1,1) PRIMARY KEY,  -- surrogate key
    user_id       VARCHAR(64)   NOT NULL UNIQUE,             -- natural key (PK fuente)
    email         VARCHAR(255),
    country       VARCHAR(8),
    created_at    DATE,
    -- auditoría ETL
    etl_loaded_at TIMESTAMP     DEFAULT GETDATE()
)
DISTSTYLE KEY
DISTKEY (user_id)
SORTKEY (user_id);


-- -----------------------------------------------------------------------------
-- 2. dim_product
-- -----------------------------------------------------------------------------
-- SCD Tipo 1: precio y categoría se actualizan en sitio.
-- Si se necesitara historial de precios usar SCD Tipo 2 con valid_from/valid_to.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_product (
    product_key   BIGINT        IDENTITY(1,1) PRIMARY KEY,
    sku           VARCHAR(64)   NOT NULL UNIQUE,
    name          VARCHAR(255),
    category      VARCHAR(100),
    price         DECIMAL(12,2),
    etl_loaded_at TIMESTAMP     DEFAULT GETDATE()
)
DISTSTYLE ALL          -- tabla pequeña → replicar en todos los nodos
SORTKEY (sku);


-- -----------------------------------------------------------------------------
-- 3. fact_order
-- -----------------------------------------------------------------------------
-- Granularidad: una fila por order_id (nivel cabecera).
-- Para granularidad por línea de orden se añadiría fact_order_line con FK a sku.
-- Claves foráneas: Redshift no las enforza, son declarativas (documentación).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_order (
    order_key       BIGINT        IDENTITY(1,1) PRIMARY KEY,
    order_id        VARCHAR(64)   NOT NULL UNIQUE,   -- natural key; UNIQUE garantiza idempotencia en UPSERT
    user_key        BIGINT        REFERENCES dim_user(user_key),
    -- fecha desnormalizada para filtros rápidos sin join a dim_date
    created_at      TIMESTAMP,
    created_date    DATE,
    amount          DECIMAL(12,2),
    currency        VARCHAR(8)    DEFAULT 'USD',
    items_count     INT,
    items_total     DECIMAL(12,2),
    promo           VARCHAR(100),
    source          VARCHAR(50),
    etl_loaded_at   TIMESTAMP     DEFAULT GETDATE()
)
DISTSTYLE KEY
DISTKEY (user_key)      -- mismo distkey que dim_user → colocation join
SORTKEY (created_date); -- queries típicas filtran por fecha


-- =============================================================================
-- QUERIES DE EJEMPLO
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Q1. Deduplicación en staging antes de UPSERT a fact_order
-- Mantiene el registro más reciente por order_id.
-- En Redshift se usa DELETE + INSERT (no hay MERGE nativo en todas las versiones).
-- -----------------------------------------------------------------------------
-- Paso 1: eliminar en destino los order_id que ya vienen en staging
DELETE FROM fact_order
WHERE order_id IN (SELECT order_id FROM fact_order_staging);

-- Paso 2: insertar desde staging (ya deduplicado por el ETL)
INSERT INTO fact_order (order_id, user_key, created_at, created_date,
                        amount, currency, items_count, items_total, promo, source)
SELECT
    s.order_id,
    u.user_key,
    s.created_at,
    s.created_date,
    s.amount,
    s.currency,
    s.items_count,
    s.items_total,
    s.promo,
    s.source
FROM fact_order_staging s
LEFT JOIN dim_user u ON u.user_id = s.user_id
QUALIFY ROW_NUMBER() OVER (PARTITION BY s.order_id ORDER BY s.created_at DESC) = 1;


-- -----------------------------------------------------------------------------
-- Q2. Revenue diario total
-- -----------------------------------------------------------------------------
SELECT
    created_date,
    COUNT(*)                        AS total_orders,
    SUM(amount)                     AS total_revenue,
    AVG(amount)                     AS avg_order_value,
    COUNT(DISTINCT user_key)        AS unique_buyers
FROM fact_order
GROUP BY created_date
ORDER BY created_date DESC;


-- -----------------------------------------------------------------------------
-- Q3. Top 5 países por revenue (últimos 30 días)
-- -----------------------------------------------------------------------------
SELECT
    u.country,
    COUNT(f.order_key)              AS orders,
    SUM(f.amount)                   AS revenue
FROM fact_order f
JOIN dim_user u ON u.user_key = f.user_key
WHERE f.created_date >= DATEADD(day, -30, CURRENT_DATE)
GROUP BY u.country
ORDER BY revenue DESC
LIMIT 5;


-- -----------------------------------------------------------------------------
-- Q4. Órdenes con promo vs sin promo
-- -----------------------------------------------------------------------------
SELECT
    CASE WHEN promo IS NOT NULL THEN 'with_promo' ELSE 'no_promo' END AS promo_flag,
    COUNT(*)        AS orders,
    SUM(amount)     AS revenue,
    AVG(amount)     AS avg_amount
FROM fact_order
GROUP BY promo_flag;


-- -----------------------------------------------------------------------------
-- Q5. Detección de duplicados residuales (control de calidad)
-- -----------------------------------------------------------------------------
SELECT order_id, COUNT(*) AS n
FROM fact_order
GROUP BY order_id
HAVING COUNT(*) > 1;