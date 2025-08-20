package org.example.flink_s3_paimon_doris_test.paimon;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.example.flink_s3_paimon_doris_test.config.AppConfig;

/**
 * Paimon表管理器
 */
public class PaimonTableManager {
    
    private final StreamTableEnvironment tableEnv;
    
    public PaimonTableManager(StreamExecutionEnvironment env) {
        this.tableEnv = StreamTableEnvironment.create(env);
        configurePaimon();
    }
    
    /**
     * 配置Paimon环境
     */
    private void configurePaimon() {
        // 设置Paimon catalog
        String catalogDDL = String.format(
            "CREATE CATALOG paimon_catalog WITH (\n" +
            "  'type' = 'paimon',\n" +
            "  'warehouse' = '%s',\n" +
            "  's3.endpoint' = '%s',\n" +
            "  's3.access-key' = '%s',\n" +
            "  's3.secret-key' = '%s',\n" +
            "  's3.path.style.access' = 'true',\n" +
            "  's3.connection.ssl.enabled' = 'false',\n" +
            "  's3.region' = '%s'\n" +
            ")",
            AppConfig.getPaimonWarehouse(),
            AppConfig.getS3Endpoint(),
            AppConfig.getS3AccessKey(),
            AppConfig.getS3SecretKey(),
            AppConfig.getS3Region());
        
        tableEnv.executeSql(catalogDDL);
        tableEnv.useCatalog("paimon_catalog");
        
        // 创建数据库
        String createDatabaseDDL = String.format(
            "CREATE DATABASE IF NOT EXISTS %s",
            AppConfig.getMySqlDatabase()
        );
        tableEnv.executeSql(createDatabaseDDL);
        tableEnv.useDatabase(AppConfig.getMySqlDatabase());
    }
    
    /**
     * 创建Paimon表
     */
    public void createTable() {
        String tableName = AppConfig.getPaimonTableName();
        
        // 创建表的DDL语句
        String createTableDDL = String.format(
            "CREATE TABLE IF NOT EXISTS %s (\n" +
            "  `id` STRING,\n" +
            "  `operation` STRING,\n" +
            "  `database` STRING,\n" +
            "  `table` STRING,\n" +
            "  `before` STRING,\n" +
            "  `after` STRING,\n" +
            "  `timestamp` BIGINT,\n" +
            "  `source` STRING,\n" +
            "  `proc_time` AS PROCTIME(),\n" +
            "  PRIMARY KEY (`id`) NOT ENFORCED\n" +
            ") WITH (\n" +
            "  'connector' = 'paimon',\n" +
            "  'bucket' = '4',\n" +
            "  'bucket-key' = 'id',\n" +
            "  'changelog-producer' = 'input',\n" +
            "  'changelog-producer.compaction-interval' = '30 s',\n" +
            "  'merge-engine' = 'deduplicate',\n" +
            "  'sequence.field' = 'timestamp',\n" +
            "  'commit.force-interval' = '5 s',\n" +
            "  'file.format' = 'parquet',\n" +
            "  'file.compression' = 'snappy',\n" +
            "  'sink.parallelism' = '%d',\n" +
            "  'sink.buffer-flush.max-rows' = '500',\n" +
            "  'sink.buffer-flush.max-size' = '5mb',\n" +
            "  'sink.buffer-flush.interval' = '1s'\n" +
            ")",
            tableName, AppConfig.getPaimonParallelism()
        );
        
        try {
            tableEnv.executeSql(createTableDDL);
            System.out.println("Paimon表创建成功: " + tableName);
        } catch (Exception e) {
            System.err.println("创建Paimon表失败: " + e.getMessage());
            throw new RuntimeException("创建Paimon表失败", e);
        }
    }
    
    /**
     * 将数据流写入 Paimon
     */
    public void writeToPaimon(DataStream<String> cdcStream) {
        // 将 JSON CDC 流转换为带 RowKind 的变更流，实现 upsert 语义
        org.apache.flink.streaming.api.datastream.DataStream<org.apache.flink.types.Row> rowStream =
            cdcStream
                .map(new org.example.flink_s3_paimon_doris_test.paimon.CdcJsonToRowMapFunction())
                .returns(
                    org.apache.flink.api.common.typeinfo.Types.ROW_NAMED(
                        new String[]{
                            "id", "operation", "database", "table", "before", "after", "timestamp", "source"
                        },
                        org.apache.flink.api.common.typeinfo.Types.STRING,
                        org.apache.flink.api.common.typeinfo.Types.STRING,
                        org.apache.flink.api.common.typeinfo.Types.STRING,
                        org.apache.flink.api.common.typeinfo.Types.STRING,
                        org.apache.flink.api.common.typeinfo.Types.STRING,
                        org.apache.flink.api.common.typeinfo.Types.STRING,
                        org.apache.flink.api.common.typeinfo.Types.LONG,
                        org.apache.flink.api.common.typeinfo.Types.STRING
                    )
                );

        // 将变更流注册为表并插入到 Paimon
        org.apache.flink.table.api.Schema schema = org.apache.flink.table.api.Schema.newBuilder()
            .column("id", org.apache.flink.table.api.DataTypes.STRING().notNull())
            .column("operation", org.apache.flink.table.api.DataTypes.STRING())
            .column("database", org.apache.flink.table.api.DataTypes.STRING())
            .column("table", org.apache.flink.table.api.DataTypes.STRING())
            .column("before", org.apache.flink.table.api.DataTypes.STRING())
            .column("after", org.apache.flink.table.api.DataTypes.STRING())
            .column("timestamp", org.apache.flink.table.api.DataTypes.BIGINT())
            .column("source", org.apache.flink.table.api.DataTypes.STRING())
            .primaryKey("id")
            .build();

        org.apache.flink.table.api.Table changelogTable = tableEnv.fromChangelogStream(rowStream, schema);

        try {
            changelogTable.executeInsert(AppConfig.getPaimonTableName());
            System.out.println("数据以 upsert 语义写入 Paimon 成功");
        } catch (Exception e) {
            System.err.println("写入 Paimon 失败: " + e.getMessage());
            throw new RuntimeException("数据插入失败", e);
        }
    }
    
    /**
     * 获取TableEnvironment
     */
    public StreamTableEnvironment getTableEnvironment() {
        return tableEnv;
    }
    
    /**
     * 检查表是否存在
     */
    public boolean tableExists(String tableName) {
        try {
            tableEnv.executeSql("DESCRIBE " + tableName);
            return true;
        } catch (Exception e) {
            return false;
        }
    }
    
    /**
     * 删除表
     */
    public void dropTable(String tableName) {
        try {
            tableEnv.executeSql("DROP TABLE IF EXISTS " + tableName);
            System.out.println("表删除成功: " + tableName);
        } catch (Exception e) {
            System.err.println("删除表失败: " + e.getMessage());
        }
    }
}