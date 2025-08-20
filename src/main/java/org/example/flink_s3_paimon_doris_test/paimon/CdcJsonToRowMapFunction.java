package org.example.flink_s3_paimon_doris_test.paimon;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

/**
 * 将自定义的 CDC JSON（由 MySqlRecordDeserializer 产出）映射为带 RowKind 的 Row，
 * 以便通过 fromChangelogStream 写入 Paimon，实现 upsert 语义。
 */
public class CdcJsonToRowMapFunction implements MapFunction<String, Row> {

    private static final long serialVersionUID = 1L;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public Row map(String value) throws Exception {
        JsonNode root = objectMapper.readTree(value);

        String id = getText(root, "id");
        String operation = getText(root, "operation");
        String database = getText(root, "database");
        String table = getText(root, "table");
        String before = getTextAllowNull(root, "before");
        String after = getTextAllowNull(root, "after");
        long timestamp = getLong(root, "timestamp", 0L);
        String source = getText(root, "source");

        RowKind kind = toRowKind(operation);

        Row row = Row.withNames();
        row.setKind(kind);
        row.setField("id", id);
        row.setField("operation", operation);
        row.setField("database", database);
        row.setField("table", table);
        row.setField("before", before);
        row.setField("after", after);
        row.setField("timestamp", timestamp);
        row.setField("source", source);
        return row;
    }

    private static RowKind toRowKind(String op) {
        if (op == null) {
            return RowKind.INSERT;
        }
        switch (op.toUpperCase()) {
            case "INSERT":
            case "READ":
                return RowKind.INSERT;
            case "UPDATE":
                return RowKind.UPDATE_AFTER; // 仅产出 AFTER，适配 upsert
            case "DELETE":
                return RowKind.DELETE;
            default:
                return RowKind.INSERT;
        }
    }

    private static String getText(JsonNode node, String field) {
        JsonNode v = node.get(field);
        return v == null || v.isNull() ? "" : v.asText("");
    }

    private static String getTextAllowNull(JsonNode node, String field) {
        JsonNode v = node.get(field);
        return v == null || v.isNull() ? null : v.asText();
    }

    private static long getLong(JsonNode node, String field, long defaultValue) {
        JsonNode v = node.get(field);
        return v == null || v.isNull() ? defaultValue : v.asLong(defaultValue);
    }
}


