# MySQL CDC + Paimon S3 + Doris 集成测试项目

## 架构概述

这是一个完整的实时数据湖架构演示项目，实现了从MySQL到Paimon S3再到Doris的端到端数据流：

```
MySQL (源数据) → Flink CDC → Paimon (数据湖) → S3 (对象存储) → Doris (OLAP分析)
```

### 架构优势

- **实时性**: 通过Flink CDC实现毫秒级数据同步
- **可靠性**: Paimon提供ACID事务支持
- **可扩展性**: S3提供无限扩展的对象存储
- **高性能**: Doris提供亚秒级查询响应
- **成本效益**: 分层存储，热数据在Paimon，冷数据在S3

## 组件说明

### 1. MySQL
- 版本: 8.0
- 端口: 3306
- 用途: 源数据存储，启用binlog用于CDC

### 2. Flink
- 版本: 1.18.1
- 端口: 8081 (Web UI)
- 用途: 流处理引擎，协调整个数据流

### 3. Paimon
- 版本: 1.2.0
- 用途: 数据湖存储，支持流式读写和ACID事务

### 4. MinIO (S3兼容)
- 端口: 9000 (API), 9001 (Web UI)
- 用途: 对象存储，存储Paimon数据文件

### 5. Doris
- 版本: 2.0.2
- 端口: 8030 (Web UI), 9030 (MySQL协议)
- 用途: OLAP分析引擎，提供高性能查询

## 快速开始

### 前置要求

- Docker & Docker Compose
- Java 8+
- Maven 3.6+

### 1. 克隆项目

```bash
git clone <your-repo>
cd flink-cdc-paimon-s3
```

### 2. 一键部署

```bash
chmod +x deploy-and-test.sh
./deploy-and-test.sh
```

### 3. 手动部署步骤

如果自动部署失败，可以按以下步骤手动部署：

#### 3.1 构建项目
```bash
mvn clean package -DskipTests
```

#### 3.2 启动服务
```bash
docker-compose up -d
```

#### 3.3 等待服务启动
```bash
# 检查服务状态
docker-compose ps
```

#### 3.4 初始化测试数据
```bash
docker exec mysql-cdc mysql -uroot -p12345678 test -e "
CREATE TABLE IF NOT EXISTS test_1 (
    id INT PRIMARY KEY AUTO_INCREMENT,
    name VARCHAR(100),
    age INT,
    email VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO test_1 (name, age, email) VALUES 
('张三', 25, 'zhangsan@example.com'),
('李四', 30, 'lisi@example.com'),
('王五', 35, 'wangwu@example.com');
"
```

#### 3.5 提交Flink作业
1. 访问 http://localhost:8081
2. 点击"Submit New Job"
3. 选择JAR文件: `target/flink-cdc-paimon-s3-1.0-SNAPSHOT.jar`
4. 设置主类: `org.example.IntegratedTestJob`
5. 点击"Submit"

### 4. 验证部署

```bash
chmod +x verify-data.sh
./verify-data.sh
```

## 访问地址

- **Flink Web UI**: http://localhost:8081
- **MinIO Web UI**: http://localhost:9001
  - 用户名: `r3VbouJiSwntARvIa8Pk`
  - 密码: `wGDsAPM3uan4FciLCZr0W6NpdztjJlHIQBqXb27E`
- **Doris Web UI**: http://localhost:8030
- **MySQL**: localhost:3306
  - 用户名: `root`
  - 密码: `12345678`

## 数据流验证

### 1. 实时数据变更测试

```bash
# 连接到MySQL
docker exec -it mysql-cdc mysql -uroot -p12345678 test

# 插入新数据
INSERT INTO test_1 (name, age, email) VALUES ('赵六', 28, 'zhaoliu@example.com');

# 更新数据
UPDATE test_1 SET age = 26 WHERE name = '张三';

# 删除数据
DELETE FROM test_1 WHERE name = '王五';
```

### 2. 在Doris中查询数据

```bash
# 连接到Doris
mysql -h localhost -P 9030 -u root

# 查询数据
USE test;
SELECT COUNT(*) FROM mysql_cdc_sync;
SELECT * FROM mysql_cdc_sync ORDER BY timestamp DESC LIMIT 10;
```

## 配置说明

### 主要配置文件

- `application.properties`: 应用配置
- `docker-compose.yml`: 服务编排配置
- `doris/fe/conf/fe.conf`: Doris FE配置
- `doris/be/conf/be.conf`: Doris BE配置

### 关键配置项

```properties
# MySQL CDC配置
mysql.hostname=localhost
mysql.port=3306
mysql.database=test
mysql.table=test_1

# S3配置
s3.endpoint=http://localhost:9000
s3.bucket=flink-cdc-data

# Paimon配置
paimon.warehouse=s3://flink-cdc-data/paimon-warehouse

# Doris配置
doris.fe.host=localhost
doris.fe.query.port=9030
```

## 故障排除

### 常见问题

1. **服务启动失败**
   ```bash
   # 查看服务日志
   docker-compose logs <service-name>
   
   # 重启服务
   docker-compose restart <service-name>
   ```

2. **Flink作业提交失败**
   - 检查Flink服务状态
   - 确认JAR文件构建成功
   - 检查主类名是否正确

3. **数据同步失败**
   - 检查MySQL binlog是否启用
   - 确认CDC连接器配置正确
   - 查看Flink作业日志

4. **Doris连接失败**
   - 检查Doris服务状态
   - 确认端口配置正确
   - 查看Doris日志

### 日志查看

```bash
# 查看所有服务日志
docker-compose logs

# 查看特定服务日志
docker-compose logs flink-jobmanager
docker-compose logs doris-fe
docker-compose logs doris-be
```

## 性能调优

### Flink调优

- 调整并行度: `flink.parallelism`
- 优化checkpoint间隔: `flink.checkpoint.interval`
- 调整内存配置: `taskmanager.memory.process.size`

### Paimon调优

- 调整bucket数量: `bucket`
- 优化文件格式: `file.format`
- 调整压缩算法: `file.compression`

### Doris调优

- 调整BE节点数量
- 优化物化视图刷新策略
- 配置合适的分桶策略

## 扩展功能

### 1. 添加更多数据源

支持PostgreSQL、Oracle等数据库的CDC连接器

### 2. 数据质量监控

集成Great Expectations等数据质量工具

### 3. 实时告警

集成Prometheus + Grafana监控告警

### 4. 数据血缘

集成Apache Atlas等数据血缘工具

## 贡献指南

欢迎提交Issue和Pull Request来改进这个项目！

## 许可证

Apache License 2.0
