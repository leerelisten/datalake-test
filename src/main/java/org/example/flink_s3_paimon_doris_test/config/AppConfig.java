package org.example.flink_s3_paimon_doris_test.config;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * 应用程序配置加载类
 */
public class AppConfig {
    private static final Properties properties = new Properties();
    
    static {
        try (InputStream inputStream = AppConfig.class.getClassLoader()
                .getResourceAsStream("application.properties")) {
            if (inputStream != null) {
                properties.load(inputStream);
            }
        } catch (IOException e) {
            throw new RuntimeException("无法加载配置文件", e);
        }
    }
    
    // MySQL 配置
    public static String getMySqlHostname() {
        return properties.getProperty("mysql.hostname", "localhost");
    }
    
    public static int getMySqlPort() {
        return Integer.parseInt(properties.getProperty("mysql.port", "3306"));
    }
    
    public static String getMySqlUsername() {
        return properties.getProperty("mysql.username", "root");
    }
    
    public static String getMySqlPassword() {
        return properties.getProperty("mysql.password", "");
    }
    
    public static String getMySqlDatabase() {
        return properties.getProperty("mysql.database", "test");
    }
    
    public static String getMySqlTable() {
        return properties.getProperty("mysql.table", "test_1");
    }
    
    public static String getMySqlServerId() {
        return properties.getProperty("mysql.server-id", "5400-5404");
    }
    
    // S3 配置
    public static String getS3Endpoint() {
        return properties.getProperty("s3.endpoint", "http://localhost:9000");
    }
    
    public static String getS3AccessKey() {
        return properties.getProperty("s3.access-key", "");
    }
    
    public static String getS3SecretKey() {
        return properties.getProperty("s3.secret-key", "");
    }
    
    public static String getS3Bucket() {
        return properties.getProperty("s3.bucket", "test");
    }
    
    public static String getS3Region() {
        return properties.getProperty("s3.region", "us-east-1");
    }
    
    // Paimon 配置
    public static String getPaimonWarehouse() {
        return properties.getProperty("paimon.warehouse", "s3://test/paimon-warehouse");
    }
    
    public static String getPaimonTableName() {
        return properties.getProperty("paimon.table.name", "mysql_cdc_sync_upsert");
    }
    
    public static long getPaimonCheckpointInterval() {
        return Long.parseLong(properties.getProperty("paimon.checkpoint.interval", "60000"));
    }
    
    public static int getPaimonParallelism() {
        return Integer.parseInt(properties.getProperty("paimon.parallelism", "4"));
    }
    
    // Flink 配置
    public static long getFlinkCheckpointInterval() {
        return Long.parseLong(properties.getProperty("flink.checkpoint.interval", "60000"));
    }
    
    public static int getFlinkParallelism() {
        return Integer.parseInt(properties.getProperty("flink.parallelism", "4"));
    }
    
    public static String getFlinkStateBackend() {
        return properties.getProperty("flink.state.backend", "filesystem");
    }
    
    public static String getFlinkStateCheckpointsDir() {
        return properties.getProperty("flink.state.checkpoints.dir", "s3://test/checkpoints");
    }
    
    // Doris 配置
    public static String getDorisFeHost() {
        return properties.getProperty("doris.fe.host", "localhost");
    }
    
    public static int getDorisFeHttpPort() {
        return Integer.parseInt(properties.getProperty("doris.fe.http.port", "8030"));
    }
    
    public static int getDorisFeQueryPort() {
        return Integer.parseInt(properties.getProperty("doris.fe.query.port", "9030"));
    }
    
    public static String getDorisUsername() {
        return properties.getProperty("doris.username", "root");
    }
    
    public static String getDorisPassword() {
        return properties.getProperty("doris.password", "");
    }
    
    public static String getDorisDatabase() {
        return properties.getProperty("doris.database", "test");
    }
    
    public static String getDorisTable() {
        return properties.getProperty("doris.table", "mysql_cdc_sync_upsert");
    }
}
