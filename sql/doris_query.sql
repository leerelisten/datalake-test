-- 外表，临时测试SQL
SELECT *
FROM s3(
        'URI' = 'http://192.168.23.235:9000/test/paimon-warehouse/test.db/mysql_cdc_sync/bucket-*/*parquet',
        's3.access_key' = 'r3VbouJiSwntARvIa8Pk',
        's3.secret_key' = 'wGDsAPM3uan4FciLCZr0W6NpdztjJlHIQBqXb27E',
        's3.endpoint' = 'http://192.168.23.235:9000',
        's3.region' = 'us-east-1',
        'format' = 'parquet',
        'use_path_style' = 'true',
        's3.disable_ssl' = 'true');



-- 创建paimon catalog
CREATE
CATALOG `paimon_s3` PROPERTIES (
    "type" = "paimon",
    "warehouse" = "s3://test/paimon-warehouse/",
    "s3.access_key" = "r3VbouJiSwntARvIa8Pk",
    "s3.secret_key" = "wGDsAPM3uan4FciLCZr0W6NpdztjJlHIQBqXb27E",
    "s3.region" = "us-east-1",
    "s3.endpoint" = "http://192.168.23.235:9000"
);

-- 切换catalog，并查询有哪些表
switch paimon_s3;
CREATE DATABASE test;
use test;

show tables;

-- 查询表
select * From paimon_s3.test.cdc_test_upsert order by cast(id as int ) desc;
select from_unixtime(1755675640)


refresh catalog paimon_s3;
select * From mysql_cdc_sync order by cast(id as int ) desc;

select * From mysql_cdc_sync_upsert;

show CREATE TABLE mysql_cdc_sync;


