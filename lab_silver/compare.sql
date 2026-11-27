CREATE OR REPLACE SECRET s3_cmp (
    TYPE s3, PROVIDER credential_chain, CHAIN 'env',
    ENDPOINT 's3.seaweedfs.adm.adaltas.cloud', URL_STYLE 'path', REGION 'us-east-1'
);

SELECT 'dbt' AS engine, COUNT(*) AS nb_orders, SUM(quantity) AS total_quantity
FROM 's3://user-l-minet-ece/silver/dbt/orders.parquet'
UNION ALL
SELECT 'spark', COUNT(*), SUM(quantity)
FROM 's3://user-l-minet-ece/silver/spark/orders.parquet/*.parquet';

SELECT 'dbt' AS engine, COUNT(*) AS nb_users FROM 's3://user-l-minet-ece/silver/dbt/users.parquet'
UNION ALL
SELECT 'spark', COUNT(*) FROM 's3://user-l-minet-ece/silver/spark/users.parquet/*.parquet';

DESCRIBE SELECT * FROM 's3://user-l-minet-ece/silver/dbt/orders.parquet';
DESCRIBE SELECT * FROM 's3://user-l-minet-ece/silver/spark/orders.parquet/*.parquet';
