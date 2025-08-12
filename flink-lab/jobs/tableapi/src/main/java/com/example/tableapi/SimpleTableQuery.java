package com.example.tableapi;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;

public class SimpleTableQuery {
    public static void main(String[] args) throws Exception {
        String path = args.length > 0 ? args[0] : "sql/words.csv";

        EnvironmentSettings settings = EnvironmentSettings.newInstance().inStreamingMode().build();
        TableEnvironment tEnv = TableEnvironment.create(settings);

        tEnv.executeSql(
            "CREATE TEMPORARY TABLE source (" +
            "  word STRING," +
            "  frequency INT" +
            ") WITH (" +
            "  'connector' = 'filesystem'," +
            "  'path' = '" + path + "'," +
            "  'format' = 'csv'" +
            ")"
        );

        tEnv.executeSql(
            "CREATE TEMPORARY TABLE sink (" +
            "  word STRING," +
            "  frequency BIGINT" +
            ") WITH (" +
            "  'connector' = 'print'" +
            ")"
        );

        tEnv.executeSql(
            "INSERT INTO sink SELECT word, SUM(frequency) FROM source GROUP BY word"
        ).await();
    }
}
