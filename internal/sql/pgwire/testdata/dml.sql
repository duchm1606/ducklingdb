CREATE TABLE t (id INT8 PRIMARY KEY, n INT2, v VARCHAR(3), x INT8 NOT NULL, f FLOAT8)
----
CREATE TABLE

INSERT INTO t (id, x) VALUES (1, 1)
----
INSERT 0 1

INSERT INTO t (x, id) VALUES (20, 2), (30, 3)
----
INSERT 0 2

INSERT INTO t VALUES (4, 1, 'abc', 4, 1), (5, DEFAULT, 'é中x', 5, 2.5)
----
INSERT 0 2

SELECT * FROM t ORDER BY id
----
id | n | v | x | f
1 | NULL | NULL | 1 | NULL
2 | NULL | NULL | 20 | NULL
3 | NULL | NULL | 30 | NULL
4 | 1 | abc | 4 | 1
5 | NULL | é中x | 5 | 2.5
SELECT 5

INSERT INTO t (id) VALUES (6)
----
ERROR 23502

INSERT INTO t (id, x) VALUES (NULL, 1)
----
ERROR 23502

INSERT INTO t (id, x, n) VALUES (6, 1, 40000)
----
ERROR 22003

INSERT INTO t (id, x, v) VALUES (6, 1, 'abcd')
----
ERROR 22001

INSERT INTO t (id, x) VALUES (6, 'six')
----
ERROR 22P02

INSERT INTO t (id, x) VALUES (6, '6')
----
INSERT 0 1

INSERT INTO t (id, x) VALUES (6, 7)
----
ERROR 23505

INSERT INTO t (id, x) VALUES (7, 7), (7, 8)
----
ERROR 23505

INSERT INTO t (id, x) VALUES (7, 7), (6, 8)
----
ERROR 23505

INSERT INTO t (id, x) VALUES (7, true)
----
ERROR 42804

INSERT INTO t (id, nosuch) VALUES (7, 7)
----
ERROR 42703

INSERT INTO t (id, id) VALUES (7, 7)
----
ERROR 42701

INSERT INTO t (id, x) VALUES (7)
----
ERROR 42601

INSERT INTO t (id) VALUES (7, 7)
----
ERROR 42601

INSERT INTO nosuch VALUES (1)
----
ERROR 42P01

SELECT id, x FROM t ORDER BY id
----
id | x
1 | 1
2 | 20
3 | 30
4 | 4
5 | 5
6 | 6
SELECT 6

INSERT INTO t (id, x) SELECT id + 100, x FROM t WHERE id < 3
----
INSERT 0 2

INSERT INTO t (id, x) SELECT id, x FROM t
----
ERROR 23505

UPDATE t SET x = x + 1, n = x WHERE id = 3
----
UPDATE 1

SELECT * FROM t WHERE id = 3
----
id | n | v | x | f
3 | 30 | NULL | 31 | NULL
SELECT 1

UPDATE t SET x = NULL WHERE id = 3
----
ERROR 23502

UPDATE t SET n = 40000 WHERE id = 3
----
ERROR 22003

UPDATE t SET nosuch = 1
----
ERROR 42703

-- DucklingDB only
UPDATE t SET x = 1, x = 2
----
ERROR 42701

UPDATE t SET x = 'a'
----
ERROR 22P02

UPDATE t SET id = 1 WHERE id = 3
----
ERROR 23505

UPDATE t SET id = id - 100 WHERE id = 105
----
UPDATE 0

UPDATE t SET id = 50 WHERE id = 3
----
UPDATE 1

UPDATE t SET f = id
----
UPDATE 8

UPDATE t SET x = DEFAULT WHERE id = 1
----
ERROR 23502

UPDATE t SET v = DEFAULT WHERE id = 4
----
UPDATE 1

UPDATE t AS z SET x = z.x * 2 WHERE z.id > 100
----
UPDATE 2

SELECT * FROM t ORDER BY id
----
id | n | v | x | f
1 | NULL | NULL | 1 | 1
2 | NULL | NULL | 20 | 2
4 | 1 | NULL | 4 | 4
5 | NULL | é中x | 5 | 5
6 | NULL | NULL | 6 | 6
50 | 30 | NULL | 31 | 50
101 | NULL | NULL | 2 | 101
102 | NULL | NULL | 40 | 102
SELECT 8

DELETE FROM t WHERE id > 100
----
DELETE 2

DELETE FROM t WHERE nosuch = 1
----
ERROR 42703

DELETE FROM t WHERE f > 5
----
DELETE 2

SELECT id FROM t ORDER BY id
----
id
1
2
4
5
SELECT 4

INSERT INTO t (id, x) VALUES (-9007199254740993, 9007199254740993)
----
INSERT 0 1

SELECT id, x FROM t WHERE id < 0
----
id | x
-9007199254740993 | 9007199254740993
SELECT 1

DELETE FROM t
----
DELETE 5

SELECT count(*) FROM t
----
count
0
SELECT 1

-- DucklingDB only
INSERT INTO t VALUES (1, 1, 'a', 1, 1) ON CONFLICT DO NOTHING
----
ERROR 0A000

-- DucklingDB only
INSERT INTO t VALUES (1, 1, 'a', 1, 1) RETURNING id
----
ERROR 0A000

-- DucklingDB only
UPDATE t SET x = 1 RETURNING id
----
ERROR 0A000

-- DucklingDB only
UPDATE t SET x = u.x FROM t AS u
----
ERROR 0A000

-- DucklingDB only
DELETE FROM t RETURNING id
----
ERROR 0A000

-- DucklingDB only
INSERT INTO t (id, x) VALUES (7, 1.5)
----
ERROR 42804

DROP TABLE t
----
DROP TABLE
