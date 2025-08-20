package org.example.flink_s3_paimon_doris_test.model;

import java.io.Serializable;
import java.util.Map;

/**
 * MySQL CDC 记录数据模型
 */
public class MySqlRecord implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String id;
    private String operation; // INSERT, UPDATE, DELETE
    private String database;
    private String table;
    private String before; // JSON string
    private String after;  // JSON string
    private Long timestamp;
    private String source;
    
    public MySqlRecord() {}
    
    public MySqlRecord(String id, String operation, String database, String table,
                       String before, String after,
                       Long timestamp, String source) {
        this.id = id;
        this.operation = operation;
        this.database = database;
        this.table = table;
        this.before = before;
        this.after = after;
        this.timestamp = timestamp;
        this.source = source;
    }
    
    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    // Getters and Setters
    public String getOperation() {
        return operation;
    }
    
    public void setOperation(String operation) {
        this.operation = operation;
    }
    
    public String getDatabase() {
        return database;
    }
    
    public void setDatabase(String database) {
        this.database = database;
    }
    
    public String getTable() {
        return table;
    }
    
    public void setTable(String table) {
        this.table = table;
    }
    
    public String getBefore() {
        return before;
    }
    
    public void setBefore(String before) {
        this.before = before;
    }
    
    public String getAfter() {
        return after;
    }
    
    public void setAfter(String after) {
        this.after = after;
    }
    
    public Long getTimestamp() {
        return timestamp;
    }
    
    public void setTimestamp(Long timestamp) {
        this.timestamp = timestamp;
    }
    
    public String getSource() {
        return source;
    }
    
    public void setSource(String source) {
        this.source = source;
    }
    
    @Override
    public String toString() {
        return "MySqlRecord{" +
                "id='" + id + '\'' +
                ", operation='" + operation + '\'' +
                ", database='" + database + '\'' +
                ", table='" + table + '\'' +
                ", before=" + before +
                ", after=" + after +
                ", timestamp=" + timestamp +
                ", source='" + source + '\'' +
                '}';
    }
}
