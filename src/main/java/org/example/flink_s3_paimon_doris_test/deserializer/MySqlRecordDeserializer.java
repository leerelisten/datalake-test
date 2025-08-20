package org.example.flink_s3_paimon_doris_test.deserializer;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.connect.source.SourceRecord;
import org.example.flink_s3_paimon_doris_test.model.MySqlRecord;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.HashMap;
import java.util.Map;

/**
 * MySQL CDC 自定义反序列化器
 */
public class MySqlRecordDeserializer extends JsonDebeziumDeserializationSchema {
    
    private static final long serialVersionUID = 1L;
    private final ObjectMapper objectMapper = new ObjectMapper();
    
    public MySqlRecordDeserializer() {
        super();
    }
    
    @Override
    public void deserialize(SourceRecord sourceRecord, Collector<String> out) throws Exception {
        if (sourceRecord == null || sourceRecord.value() == null) {
            return;
        }
        
        // 先使用父类方法解析为JSON
        super.deserialize(sourceRecord, new Collector<String>() {
            @Override
            public void collect(String json) {
                try {
                    MySqlRecord record = parseJsonToRecord(json);
                    if (record != null) {
                        // 将MySqlRecord转换回JSON字符串输出
                        String recordJson = objectMapper.writeValueAsString(record);
                        out.collect(recordJson);
                    }
                } catch (Exception e) {
                    // 记录解析错误但继续处理
                    System.err.println("解析JSON失败: " + e.getMessage());
                }
            }
            
            @Override
            public void close() {
                // 不需要实现
            }
        });
    }
    
    private MySqlRecord parseJsonToRecord(String json) throws Exception {
        JsonNode rootNode = objectMapper.readTree(json);
        
        // 解析操作类型
        String operation = extractOperation(rootNode);
        
        // 解析元数据
        JsonNode sourceNode = rootNode.get("source");
        String database = sourceNode != null ? sourceNode.get("db").asText() : "";
        String table = sourceNode != null ? sourceNode.get("table").asText() : "";
        Long timestamp = sourceNode != null ? sourceNode.get("ts_ms").asLong() : 0L;
        
        // 解析数据
        JsonNode beforeNode = rootNode.get("before");
        JsonNode afterNode = rootNode.get("after");

        String beforeStr = beforeNode == null || beforeNode.isNull() ? null : beforeNode.toString();
        String afterStr = afterNode == null || afterNode.isNull() ? null : afterNode.toString();

        // 提取主键 id（兼容 pk_id 或 id；优先 after，再 before；最后使用时间戳字符串保证非空）
        String id = null;
        if (afterNode != null) {
            if (afterNode.has("pk_id") && !afterNode.get("pk_id").isNull()) {
                id = afterNode.get("pk_id").asText();
            } else if (afterNode.has("id") && !afterNode.get("id").isNull()) {
                id = afterNode.get("id").asText();
            }
        }
        if (id == null && beforeNode != null) {
            if (beforeNode.has("pk_id") && !beforeNode.get("pk_id").isNull()) {
                id = beforeNode.get("pk_id").asText();
            } else if (beforeNode.has("id") && !beforeNode.get("id").isNull()) {
                id = beforeNode.get("id").asText();
            }
        }
        // 无 id 则跳过
        if (id == null || id.isEmpty()) {
            return null;
        }

        return new MySqlRecord(id, operation, database, table, beforeStr, afterStr, timestamp, "mysql");
    }
    
    private String extractOperation(JsonNode rootNode) {
        JsonNode opNode = rootNode.get("op");
        if (opNode == null) {
            return "UNKNOWN";
        }
        
        String operation = opNode.asText();
        switch (operation) {
            case "c": return "INSERT";
            case "u": return "UPDATE";
            case "d": return "DELETE";
            case "r": return "READ";
            default: return operation.toUpperCase();
        }
    }
    
    // 移除复杂 Map 解析，直接使用原始 JSON 字符串，便于 Table SQL 处理
    
    @Override
    public TypeInformation<String> getProducedType() {
        return TypeInformation.of(String.class);
    }
}
