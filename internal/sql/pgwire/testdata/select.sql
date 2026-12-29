CREATE TABLE t (a INT8 PRIMARY KEY, b TEXT, c FLOAT8, d BOOL)
----
CREATE TABLE

INSERT INTO t VALUES (3, 'x', 1.5, true), (1, 'y', NULL, false), (-2, NULL, 0.25, NULL), (10, 'x', -1, true), (7, '', 1.5, false)
----
INSERT 0 5

SELECT * FROM t ORDER BY a
----
a | b | c | d
-2 | NULL | 0.25 | NULL
1 | y | NULL | f
3 | x | 1.5 | t
7 | '' | 1.5 | f
10 | x | -1 | t
SELECT 5

SELECT a FROM t WHERE a > 1 ORDER BY a
----
a
3
7
10
SELECT 3

SELECT a FROM t WHERE a >= 1 AND a < 10 ORDER BY a
----
a
1
3
7
SELECT 3

SELECT a FROM t WHERE 1 < a AND 7 >= a ORDER BY a DESC
----
a
7
3
SELECT 2

SELECT a FROM t WHERE a > 3 AND a < 3
----
SELECT 0

SELECT a FROM t WHERE a > 5 AND a < 2
----
SELECT 0

SELECT a FROM t WHERE a = 3 AND a = 1
----
SELECT 0

SELECT a FROM t WHERE a = 3 OR a = 1 ORDER BY a
----
a
1
3
SELECT 2

SELECT a FROM t WHERE a = '7'
----
a
7
SELECT 1

SELECT a FROM t WHERE a = NULL
----
SELECT 0

SELECT a FROM t WHERE a > 1.5::float8 ORDER BY a
----
a
3
7
10
SELECT 3

SELECT a FROM t WHERE a + 1 = 4
----
a
3
SELECT 1

SELECT a FROM t WHERE a <> 3 ORDER BY 1
----
a
-2
1
7
10
SELECT 4

SELECT a FROM t WHERE a = 9223372036854775807 OR a > 9223372036854775806
----
SELECT 0

SELECT a FROM t WHERE a <= 9223372036854775807 AND a >= -9223372036854775808 ORDER BY a
----
a
-2
1
3
7
10
SELECT 5

SELECT a FROM t WHERE b = 'x' ORDER BY a
----
a
3
10
SELECT 2

SELECT a FROM t WHERE b IS NULL
----
a
-2
SELECT 1

SELECT a FROM t WHERE d ORDER BY a
----
a
3
10
SELECT 2

SELECT a FROM t WHERE NOT d ORDER BY a
----
a
1
7
SELECT 2

SELECT a FROM t WHERE c > 0 AND d ORDER BY a
----
a
3
SELECT 1

SELECT a, c FROM t ORDER BY c, a
----
a | c
10 | -1
-2 | 0.25
3 | 1.5
7 | 1.5
1 | NULL
SELECT 5

SELECT a, c FROM t ORDER BY c DESC, a DESC
----
a | c
1 | NULL
7 | 1.5
3 | 1.5
-2 | 0.25
10 | -1
SELECT 5

SELECT a, c FROM t ORDER BY c DESC NULLS LAST, a
----
a | c
3 | 1.5
7 | 1.5
-2 | 0.25
10 | -1
1 | NULL
SELECT 5

SELECT a, c FROM t ORDER BY c NULLS FIRST, a
----
a | c
1 | NULL
10 | -1
-2 | 0.25
3 | 1.5
7 | 1.5
SELECT 5

SELECT a * 2 AS double FROM t ORDER BY double
----
double
-4
2
6
14
20
SELECT 5

SELECT a FROM t ORDER BY -a
----
a
10
7
3
1
-2
SELECT 5

SELECT -a AS a FROM t ORDER BY a
----
a
-10
-7
-3
-1
2
SELECT 5

SELECT b FROM t ORDER BY a
----
b
NULL
y
x
''
x
SELECT 5

SELECT a AS x, b AS x FROM t ORDER BY x
----
ERROR 42702

SELECT a FROM t ORDER BY 2
----
ERROR 42P10

SELECT a FROM t ORDER BY nosuch
----
ERROR 42703

SELECT a FROM t ORDER BY a LIMIT 2
----
a
-2
1
SELECT 2

SELECT a FROM t ORDER BY a LIMIT 2 OFFSET 1
----
a
1
3
SELECT 2

SELECT a FROM t ORDER BY a OFFSET 3
----
a
7
10
SELECT 2

SELECT a FROM t ORDER BY a LIMIT 2 OFFSET 100
----
SELECT 0

SELECT a FROM t ORDER BY a LIMIT NULL
----
a
-2
1
3
7
10
SELECT 5

SELECT a FROM t LIMIT -1
----
ERROR 2201W

SELECT DISTINCT b FROM t ORDER BY b
----
b
''
x
y
NULL
SELECT 4

SELECT DISTINCT c, d FROM t ORDER BY c, d
----
c | d
-1 | t
0.25 | NULL
1.5 | f
1.5 | t
NULL | f
SELECT 5

SELECT DISTINCT b FROM t ORDER BY a
----
ERROR 42P10

SELECT t.a, t.b FROM t WHERE t.a = 1
----
a | b
1 | y
SELECT 1

SELECT x.a FROM t AS x WHERE x.a = 1
----
a
1
SELECT 1

SELECT t.a FROM t AS x
----
ERROR 42P01

SELECT x.* FROM t x WHERE a = 1
----
a | b | c | d
1 | y | NULL | f
SELECT 1

SELECT *, a + 1 AS next FROM t WHERE a = 1
----
a | b | c | d | next
1 | y | NULL | f | 2
SELECT 1

SELECT nosuch FROM t
----
ERROR 42703

SELECT * FROM nosuch
----
ERROR 42P01

SELECT * FROM public.t WHERE a = 1
----
a | b | c | d
1 | y | NULL | f
SELECT 1

SELECT * FROM other.t
----
ERROR 42P01

SELECT s.n FROM (SELECT a AS n FROM t WHERE a > 0) AS s WHERE s.n < 5 ORDER BY n
----
n
1
3
SELECT 2

SELECT * FROM (SELECT a FROM t ORDER BY a LIMIT 2) AS s ORDER BY a DESC
----
a
1
-2
SELECT 2

SELECT a FROM (VALUES (1), (2)) AS s
----
ERROR 42703

SELECT column1, column2 FROM (VALUES (1, 'a'), (2, 'b')) AS s ORDER BY column1 DESC
----
column1 | column2
2 | b
1 | a
SELECT 2

SELECT * FROM t WHERE a = 1 FOR UPDATE
----
a | b | c | d
1 | y | NULL | f
SELECT 1

DROP TABLE t
----
DROP TABLE
