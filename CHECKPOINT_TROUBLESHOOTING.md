# Flink S3 Checkpoint 故障排除指南

## 问题描述

Flink作业在S3上运行时，经常出现以下错误：
```
org.apache.hadoop.fs.PathIsNotEmptyDirectoryException: `s3://test/checkpoints/940689a77def20088c3c8c3f33d268f0/chk-60': Directory is not empty
```

## 问题原因

1. **S3文件系统特性**：S3是对象存储，不是真正的文件系统，目录操作不够稳定
2. **Checkpoint清理失败**：Flink在创建新checkpoint时，无法清理旧的checkpoint目录
3. **网络连接问题**：S3连接不稳定，导致清理操作失败
4. **Checkpoint过于频繁**：60秒的checkpoint间隔可能过于频繁

## 解决方案

### 1. 代码层面优化

已在 `FlinkCdcPaimonS3Job.java` 中添加了以下配置：

```java
// S3连接优化配置
flinkConfig.setString("fs.s3a.connection.maximum", "1000");
flinkConfig.setString("fs.s3a.connection.timeout", "500000");
flinkConfig.setString("fs.s3a.connection.ttl", "3600000");
flinkConfig.setString("fs.s3a.connection.idle", "600000");
flinkConfig.setString("fs.s3a.retry.limit", "10");
flinkConfig.setString("fs.s3a.retry.interval", "1000");

// Checkpoint配置优化
env.getCheckpointConfig().setCheckpointTimeout(600000); // 10分钟超时
env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000); // 最小间隔30秒
env.getCheckpointConfig().setMaxConcurrentCheckpoints(1); // 最大并发checkpoint数为1
```

### 2. 配置文件优化

已将checkpoint间隔从60秒增加到300秒（5分钟）：
```properties
flink.checkpoint.interval=300000
paimon.checkpoint.interval=300000
```

### 3. 手动清理脚本

使用 `cleanup-checkpoints.sh` 脚本清理S3上的旧checkpoint目录：

```bash
./cleanup-checkpoints.sh
```

### 4. 其他解决方案

#### 方案A：使用本地文件系统作为状态后端
```properties
flink.state.backend=filesystem
flink.state.checkpoints.dir=file:///tmp/flink-checkpoints
```

#### 方案B：使用RocksDB状态后端
```properties
flink.state.backend=rocksdb
flink.state.checkpoints.dir=s3://test/checkpoints
```

#### 方案C：禁用checkpoint（仅用于测试）
```java
// 在代码中注释掉
// env.enableCheckpointing(AppConfig.getFlinkCheckpointInterval());
```

## 预防措施

1. **定期清理**：定期运行清理脚本
2. **监控checkpoint状态**：关注Flink UI中的checkpoint状态
3. **合理设置间隔**：根据数据量和业务需求设置合适的checkpoint间隔
4. **网络稳定性**：确保S3连接稳定

## 验证修复

1. 运行清理脚本：`./cleanup-checkpoints.sh`
2. 重启Flink作业
3. 监控checkpoint状态，确认不再出现清理失败错误
4. 观察作业稳定性

## 注意事项

- 清理checkpoint目录会丢失状态信息，确保作业可以从头开始
- 如果使用外部化checkpoint，清理后需要重新初始化状态
- 生产环境建议使用更稳定的存储方案或增加重试机制
