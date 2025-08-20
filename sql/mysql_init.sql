USE test;

SELECT *
FROM test.test_1
ORDER BY id DESC;


UPDATE test.test_1
SET name        = 'liyifei'
  , age         = 40
  , create_time = '2025-07-01 23:15:18'
  , update_time = '2025-08-20 10:55:21'
WHERE id = 63;



INSERT INTO test.test_1 (name, age, create_time, update_time)
VALUES ('test', 18, '2026-07-01 23:12:31', CURRENT_TIME);
INSERT INTO test.test_1 (name, age, create_time, update_time)
VALUES ('test1', 19, '2026-07-01 23:13:17', CURRENT_TIME);
INSERT INTO test.test_1 (name, age, create_time, update_time)
VALUES ('test2', 20, '2026-07-01 23:14:03', CURRENT_TIME);
INSERT INTO test.test_1 (name, age, create_time, update_time)
VALUES ('test3', 21, '2026-07-01 23:15:15', CURRENT_TIME);
INSERT INTO test.test_1 (name, age, create_time, update_time)
VALUES ('test4', 22, '2026-07-01 23:15:17', CURRENT_TIME);
INSERT INTO test.test_1 (name, age, create_time, update_time)
VALUES ('test5', 23, '2025-07-01 23:15:18', CURRENT_TIME);
INSERT INTO test.test_1 (name, age, create_time, update_time)
VALUES ('test6', 24, '2025-07-01 23:15:18', CURRENT_TIME);
INSERT INTO test.test_1 (name, age, create_time, update_time)
VALUES ('test10', 28, '2025-07-01 23:47:34', CURRENT_TIME);
INSERT INTO test.test_1 (name, age, create_time, update_time)
VALUES ('test9', 27, '2025-07-01 23:47:35', CURRENT_TIME);

UPDATE test.test_1
SET name        = 'liyifei'
  , age         = 50
  , create_time = '2025-07-01 23:15:18'
  , update_time = '2025-08-20 10:55:21'
WHERE id = 63;

INSERT INTO test.test_1 ( name, age, create_time, update_time)
VALUES ( 'sdfa', 23, '2025-07-01 23:15:18', '2025-08-20 10:55:21');
