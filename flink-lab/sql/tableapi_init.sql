CREATE TEMPORARY TABLE source (
  word STRING,
  frequency INT
) WITH (
  'connector' = 'filesystem',
  'path' = '/opt/flink/sql/words.csv',
  'format' = 'csv'
);

CREATE TEMPORARY TABLE sink (
  word STRING,
  frequency BIGINT
) WITH (
  'connector' = 'print'
);

INSERT INTO sink
SELECT word, SUM(frequency) FROM source GROUP BY word;
