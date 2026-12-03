-- NIVEL 1 

--  EJERCICIO 1
-- consulta sobre tabla no optimizada
SELECT
    t.*,
    c.company_name,
    c.country
FROM `sprint3-analytics-gius.sprint3_silver.transactions_clean` AS t
JOIN `sprint3-analytics-gius.sprint3_silver.companies_clean` AS c
    ON t.business_id = c.company_id
WHERE
    c.country = 'Germany'
    AND DATE(t.timestamp) = '2022-03-12';
 
 --  EJERCICIO 2
-- creo nueva tabla con datas recientes

CREATE OR REPLACE TABLE
    `sprint3-analytics-gius.sprint3_silver.transactions_recent` AS

SELECT
    * EXCEPT(timestamp),
    TIMESTAMP_SUB(
        CURRENT_TIMESTAMP(),
        INTERVAL CAST(RAND() * 50 AS INT64) DAY
    ) AS timestamp
FROM
    `sprint3-analytics-gius.sprint3_silver.transactions_clean`;

-- creo tabla optimizada en gold

CREATE OR REPLACE TABLE
    `sprint3-analytics-gius.sprint3_gold.fact_transactions_optimized`
PARTITION BY DATE(timestamp)
CLUSTER BY business_id
AS

SELECT *
FROM
    `sprint3-analytics-gius.sprint3_silver.transactions_recent`;
 
 -- Exercici 3: La Prova del Cotó (Benchmark)
 -- esaminamos los recursos utilizados en las dos tablas 
SELECT *
FROM
    `sprint3-analytics-gius.sprint3_silver.transactions_recent`
WHERE
    DATE(timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY);

-- miramos en la tabla del dataset gold
SELECT *
FROM
    `sprint3-analytics-gius.sprint3_gold.fact_transactions_optimized`
WHERE
    DATE(timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY);
    
-- Exercici 4
-- creo tabla sumas por dia
CREATE OR REPLACE MATERIALIZED VIEW
    `sprint3-analytics-gius.sprint3_gold.mv_daily_sales` AS

SELECT
    DATE(timestamp) AS data,
    SUM(amount) AS vendite_totali
FROM
    `sprint3-analytics-gius.sprint3_gold.fact_transactions_optimized`
WHERE
    declined = 0
GROUP BY
    data;

-- verifico vendas
SELECT
    data,
    vendite_totali
FROM
    `sprint3-analytics-gius.sprint3_gold.mv_daily_sales`
ORDER BY
    data;
    
-- Nivell 1    
-- Exercici 1: Perfilat de Clients VIP (Mètriques Agregades amb CTEs)
-- Creo una CTE VIP_Stats
WITH vip_stats AS (
    SELECT
        user_id,
        ROUND(SUM(amount), 2) AS total_spent,
        COUNT(*) AS purchase_count,
        ROUND(AVG(amount), 2) AS avg_purchase,
        MAX(amount) AS max_purchase
    FROM
        `sprint3-analytics-gius.sprint3_silver.transactions_clean`
    WHERE
        declined = 0
    GROUP BY
        user_id
    HAVING
        SUM(amount) > 500
)

SELECT
    v.user_id,
    CONCAT(u.name, ' ', u.surname) AS full_name,
    u.email,
    v.purchase_count,
    v.avg_purchase,
    v.max_purchase,
    v.total_spent
FROM
    vip_stats AS v
JOIN
    `sprint3-analytics-gius.sprint3_silver.users_combined` AS u
    ON v.user_id = u.user_id
ORDER BY
    v.total_spent DESC;

-- Exercici 2: Anàlisi de Tendències (Window Functions sobre Vistes)
WITH daily_trends AS (
    SELECT
        data,
        vendite_totali AS sales_today,
        LAG(vendite_totali) OVER (
            ORDER BY data
        ) AS sales_yesterday
    FROM
        `sprint3-analytics-gius.sprint3_gold.mv_daily_sales`
)

SELECT
    data,
    ROUND(sales_today, 2) AS sales_today,
    ROUND(sales_yesterday, 2) AS sales_yesterday,
    ROUND(
        SAFE_DIVIDE(
            sales_today - sales_yesterday,
            sales_yesterday
        ) * 100,
        2
    ) AS percentage_diff
FROM
    daily_trends
ORDER BY
    data;
    
-- Exercici 3: Totals Acumulats (Running Totals sobre Vistes)
SELECT
    data,
    ROUND(vendite_totali, 2) AS daily_sales,
    ROUND(
        SUM(vendite_totali) OVER (
            PARTITION BY EXTRACT(YEAR FROM data)
            ORDER BY data
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ),
        2
    ) AS ytd_sales
FROM
    `sprint3-analytics-gius.sprint3_gold.mv_daily_sales`
ORDER BY
    data;
    
-- Exercici 4: Fidelització i Valor del Client (Filtratge Avançat)

WITH first_purchases AS (
    SELECT
        user_id,
        timestamp,
        amount,
        ROW_NUMBER() OVER (
            PARTITION BY user_id
            ORDER BY timestamp
        ) AS purchase_number
    FROM
        `sprint3-analytics-gius.sprint3_silver.transactions_clean`
    WHERE
        declined = 0
    QUALIFY
        purchase_number <= 3
),

customer_stats AS (
    SELECT
        user_id,
        ROUND(AVG(amount), 2) AS avg_first_3,
        MAX(IF(purchase_number = 3, timestamp, NULL)) AS third_purchase_date,
        MAX(IF(purchase_number = 3, amount, NULL)) AS third_purchase_amount
    FROM
        first_purchases
    GROUP BY
        user_id
    HAVING
        COUNT(*) = 3
)

SELECT
    c.user_id,
    CONCAT(u.name, ' ', u.surname) AS full_name,
    u.email,
    c.third_purchase_date,
    c.third_purchase_amount,
    c.avg_first_3
FROM
    customer_stats AS c
JOIN
    `sprint3-analytics-gius.sprint3_silver.users_combined` AS u
    ON c.user_id = u.user_id
ORDER BY
    c.user_id;
    
-- Nivell 3: Analytics Engineering (Arrays & Automatització)

-- Exercici 1: Desanidament i Aplanament de Dades (Unnesting)

CREATE OR REPLACE TABLE
    `sprint3-analytics-gius.sprint3_gold.dim_transactions_flat` AS

SELECT
    t.transaction_id,
    t.timestamp,
    t.amount AS total_ticket,
    p.product_id,
    p.name AS product_name,
    p.price AS product_price
FROM
    `sprint3-analytics-gius.sprint3_silver.transactions_clean` AS t
CROSS JOIN
    UNNEST(t.product_ids) AS product_id
JOIN
    `sprint3-analytics-gius.sprint3_silver.products_clean` AS p
    ON product_id = p.product_id
WHERE
    t.declined = 0;
    
-- Exercici 2: El Rànquing de Vendes (Agregació Simple)

SELECT
    product_id,
    product_name,
    COUNT(*) AS units_sold
FROM
    `sprint3-analytics-gius.sprint3_gold.dim_transactions_flat`
GROUP BY
    product_id,
    product_name
ORDER BY
    units_sold DESC
LIMIT 5;

-- Exercici 3: Automatització del Pipeline i Visualització

-- creo funzione
CREATE OR REPLACE FUNCTION
    `sprint3-analytics-gius.sprint3_gold.calculate_tax`(amount FLOAT64)
RETURNS FLOAT64
AS (
    amount * 1.21
);

-- anado columna precio mas iva

CREATE OR REPLACE TABLE
    `sprint3-analytics-gius.sprint3_gold.dim_transactions_flat` AS
SELECT
    t.transaction_id,
    t.timestamp,
    t.amount AS total_ticket,
    p.product_id,
    p.name AS product_name,
    p.price AS product_price,
    `sprint3-analytics-gius.sprint3_gold.calculate_tax`(p.price) AS product_price_tax_inc
FROM
    `sprint3-analytics-gius.sprint3_silver.transactions_clean` AS t
CROSS JOIN
    UNNEST(t.product_ids) AS product_id
JOIN
    `sprint3-analytics-gius.sprint3_silver.products_clean` AS p
    ON product_id = p.product_id
WHERE
    t.declined = 0;
    


