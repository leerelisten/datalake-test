package org.example.flink_s3_paimon_doris_test;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;

import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.example.flink_s3_paimon_doris_test.config.AppConfig;
import org.example.flink_s3_paimon_doris_test.deserializer.MySqlRecordDeserializer;
import org.example.flink_s3_paimon_doris_test.paimon.PaimonTableManager;

import java.util.Arrays;
import java.util.List;

public class PaimonS3TestJob {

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
        
        // 打印测试数据到控制台
        cdcStream.print("MySQL CDC Data");
        
        // 将数据流写入 Paimon
        paimonManager.writeToPaimon(cdcStream);
        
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
        
        // 启用 checkpoint
        env.enableCheckpointing(AppConfig.getFlinkCheckpointInterval());
        
        // 配置 S3 访问参数
        Configuration flinkConfig = new Configuration();
        flinkConfig.setString("s3.access-key", AppConfig.getS3AccessKey());
        flinkConfig.setString("s3.secret-key", AppConfig.getS3SecretKey());
        flinkConfig.setString("s3.endpoint", AppConfig.getS3Endpoint());
        flinkConfig.setString("s3.path.style.access", "true");
        flinkConfig.setString("s3.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
        
        env.configure(flinkConfig);
        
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
                .serverId("5400-5404") // 设置唯一的服务器ID
                .startupOptions(StartupOptions.initial())
                .build();
    }
}