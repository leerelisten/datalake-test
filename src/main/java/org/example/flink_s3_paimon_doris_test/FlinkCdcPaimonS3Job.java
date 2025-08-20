package org.example.flink_s3_paimon_doris_test;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.example.flink_s3_paimon_doris_test.config.AppConfig;
import org.example.flink_s3_paimon_doris_test.deserializer.MySqlRecordDeserializer;
import org.example.flink_s3_paimon_doris_test.paimon.PaimonTableManager;

/**
 * Flink CDC MySQL 到 Paimon S3 的主作业类
 */
public class FlinkCdcPaimonS3Job {

    public static void main(String[] args) throws Exception {
        // 创建 Flink 执行环境
        StreamExecutionEnvironment env = createStreamExecutionEnvironment();
        
        // 创建 Paimon 表管理器
        PaimonTableManager paimonManager = new PaimonTableManager(env);
        
        // 创建 Paimon 表
        paimonManager.createTable();
        
        // 创建 MySQL CDC Source
        MySqlSource<String> mySqlSource = createMySqlSource();
        
        // 读取数据流
        DataStream<String> cdcStream = env.fromSource(
                mySqlSource, 
                WatermarkStrategy.noWatermarks(), 
                "MySQL CDC Source");
        
        // 转换数据流并写入 Paimon
        writeToPaimon(cdcStream, paimonManager);
        
        // 执行任务
        env.execute("Flink CDC MySQL to Paimon S3 Job");
    }
    
    /**
     * 创建并配置 Flink 执行环境
     */
    private static StreamExecutionEnvironment createStreamExecutionEnvironment() {
        // 创建 Flink 执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // 设置并行度
        env.setParallelism(AppConfig.getFlinkParallelism());
        
        // 配置 S3 访问参数（先配置再启用 checkpoint）
        Configuration flinkConfig = new Configuration();
        flinkConfig.setString("s3.access-key", AppConfig.getS3AccessKey());
        flinkConfig.setString("s3.secret-key", AppConfig.getS3SecretKey());
        flinkConfig.setString("s3.endpoint", AppConfig.getS3Endpoint());
        flinkConfig.setString("s3.path.style.access", "true");
        // 同步注入 Hadoop S3A 所需键，确保 checkpoint/storage 端也能拿到凭证
        flinkConfig.setString("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
        flinkConfig.setString("fs.s3a.access.key", AppConfig.getS3AccessKey());
        flinkConfig.setString("fs.s3a.secret.key", AppConfig.getS3SecretKey());
        flinkConfig.setString("fs.s3a.endpoint", AppConfig.getS3Endpoint());
        flinkConfig.setString("fs.s3a.path.style.access", "true");
        flinkConfig.setString("fs.s3a.connection.ssl.enabled", "false");
        flinkConfig.setString("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
        // 按桶覆盖
        String bucket = AppConfig.getS3Bucket();
        flinkConfig.setString("fs.s3a.bucket." + bucket + ".endpoint", AppConfig.getS3Endpoint());
        flinkConfig.setString("fs.s3a.bucket." + bucket + ".access.key", AppConfig.getS3AccessKey());
        flinkConfig.setString("fs.s3a.bucket." + bucket + ".secret.key", AppConfig.getS3SecretKey());
        flinkConfig.setString("fs.s3a.bucket." + bucket + ".path.style.access", "true");
        flinkConfig.setString("fs.s3a.bucket." + bucket + ".connection.ssl.enabled", "false");
        
        // 配置状态后端
        flinkConfig.setString("state.backend", AppConfig.getFlinkStateBackend());
        flinkConfig.setString("state.checkpoints.dir", AppConfig.getFlinkStateCheckpointsDir());
        
        // 添加S3 checkpoint相关配置，解决目录清理失败问题
        flinkConfig.setString("fs.s3a.connection.maximum", "1000");
        flinkConfig.setString("fs.s3a.connection.timeout", "500000");
        flinkConfig.setString("fs.s3a.connection.ttl", "3600000");
        flinkConfig.setString("fs.s3a.connection.idle", "600000");
        flinkConfig.setString("fs.s3a.retry.limit", "10");
        flinkConfig.setString("fs.s3a.retry.interval", "1000");
        flinkConfig.setString("fs.s3a.retry.throttle.limit", "100");
        flinkConfig.setString("fs.s3a.retry.throttle.interval", "1000");
        
        env.configure(flinkConfig);
        
        // 启用 checkpoint（放到最后）
        env.enableCheckpointing(AppConfig.getFlinkCheckpointInterval());
        
        // 配置checkpoint参数，解决S3清理问题
        env.getCheckpointConfig().setCheckpointTimeout(600000); // 10分钟超时
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000); // 最小间隔30秒
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1); // 最大并发checkpoint数为1
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(
            org.apache.flink.streaming.api.environment.CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.getCheckpointConfig().setCheckpointStorage(AppConfig.getFlinkStateCheckpointsDir());
        
        return env;
    }
    
    /**
     * 创建 MySQL CDC Source
     */
    private static MySqlSource<String> createMySqlSource() {
        return MySqlSource.<String>builder()
                .hostname(AppConfig.getMySqlHostname())
                .port(AppConfig.getMySqlPort())
                .databaseList(AppConfig.getMySqlDatabase())
                .tableList(AppConfig.getMySqlDatabase() + "." + AppConfig.getMySqlTable())
                .username(AppConfig.getMySqlUsername())
                .password(AppConfig.getMySqlPassword())
                .deserializer(new MySqlRecordDeserializer())
                .serverId(AppConfig.getMySqlServerId()) // 使用可配置的唯一服务器ID
                .startupOptions(StartupOptions.initial())
                .build();
    }
    
    /**
     * 将数据流写入 Paimon
     */
    private static void writeToPaimon(DataStream<String> cdcStream, PaimonTableManager paimonManager) {
        // 统一委托给 PaimonTableManager，内部使用 JSON_VALUE 解析字符串JSON
        paimonManager.writeToPaimon(cdcStream);
    }
}