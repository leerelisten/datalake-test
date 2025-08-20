package org.example.flink_s3_paimon_doris_test;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.debezium.JsonDebeziumDeserializationSchema;

/**
 * 简单的Flink CDC MySQL到Paimon S3作业
 */
public class SimpleFlinkCdcJob {

    public static void main(String[] args) throws Exception {
        // 创建Flink执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // 基本配置
        env.setParallelism(1);
        env.enableCheckpointing(10000); // 10秒checkpoint
        
        // 配置S3访问
        Configuration config = new Configuration();
        config.setString("s3.access-key", "r3VbouJiSwntARvIa8Pk");
        config.setString("s3.secret-key", "wGDsAPM3uan4FciLCZr0W6NpdztjJlHIQBqXb27E");
        config.setString("s3.endpoint", "http://localhost:9000");
        config.setString("s3.path.style.access", "true");
        env.configure(config);
        
        // 创建MySQL CDC Source
        MySqlSource<String> mySqlSource = MySqlSource.<String>builder()
                .hostname("localhost")
                .port(3306)
                .databaseList("test")
                .tableList("test.test_1")
                .username("root")
                .password("12345678")
                .deserializer(new JsonDebeziumDeserializationSchema())
                .serverId("5600-5604")
                .startupOptions(org.apache.flink.cdc.connectors.mysql.table.StartupOptions.initial())
                .build();
        
        // 读取数据流
        DataStream<String> cdcStream = env.fromSource(
                mySqlSource,
                WatermarkStrategy.noWatermarks(),
                "MySQL CDC Source"
        );
        
        // 打印数据到控制台（用于调试）
        cdcStream.print("CDC Data");
        
        // 执行作业
        env.execute("Simple MySQL CDC to Paimon S3 Job");
    }
}
