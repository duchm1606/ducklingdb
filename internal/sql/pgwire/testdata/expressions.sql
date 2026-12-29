SELECT 1 + 2 * 3, (1 + 2) * 3, 7 / 2, -7 / 2, 7 % 3, -7 % 3, 2 - 3 - 4
----
?column? | ?column? | ?column? | ?column? | ?column? | ?column? | ?column?
7 | 9 | 3 | -3 | 1 | -1 | -5
SELECT 1

SELECT 1.5::float8 + 1, 7 / 2.0::float8, 1e10::float8, 1e20::float8, 0.1::float8 + 0.2::float8, -0.5::float8
----
?column? | ?column? | float8 | float8 | ?column? | ?column?
2.5 | 3.5 | 10000000000 | 1e+20 | 0.30000000000000004 | -0.5
SELECT 1

SELECT 1 = 1, 1 <> 1, 1 < 2, 2 <= 1, 'a' < 'b', 'a' > 'B', true > false
----
?column? | ?column? | ?column? | ?column? | ?column? | ?column? | ?column?
t | f | t | f | t | t | t
SELECT 1

SELECT 1 = NULL, NULL IS NULL, 1 IS NULL, 1 IS NOT NULL, NULL AND false, NULL AND true, NULL OR true, NULL OR false, NOT NULL
----
?column? | ?column? | ?column? | ?column? | ?column? | ?column? | ?column? | ?column? | ?column?
NULL | t | f | t | f | NULL | t | NULL | NULL
SELECT 1

SELECT 1 IS DISTINCT FROM NULL, NULL IS DISTINCT FROM NULL, 1 IS NOT DISTINCT FROM 1
----
?column? | ?column? | ?column?
t | f | t
SELECT 1

SELECT true IS TRUE, false IS NOT TRUE, NULL IS TRUE, NULL IS NOT FALSE
----
?column? | ?column? | ?column? | ?column?
t | t | f | t
SELECT 1

SELECT 1 IN (1, 2), 3 IN (1, 2), 3 IN (1, NULL), 1 IN (1, NULL), 3 NOT IN (1, 2), 3 NOT IN (1, NULL), NULL IN (1)
----
?column? | ?column? | ?column? | ?column? | ?column? | ?column? | ?column?
t | f | NULL | t | t | NULL | NULL
SELECT 1

SELECT 2 BETWEEN 1 AND 3, 0 BETWEEN 1 AND 3, 2 NOT BETWEEN 1 AND 3, 2 BETWEEN 3 AND 1, NULL BETWEEN 1 AND 2, 5 BETWEEN NULL AND 1
----
?column? | ?column? | ?column? | ?column? | ?column? | ?column?
t | f | f | f | NULL | f
SELECT 1

SELECT 'abc' LIKE 'a%', 'abc' LIKE '_b_', 'abc' LIKE 'b', 'a%c' LIKE 'a\%c', 'abc' LIKE 'a\%c', 'ABC' ILIKE 'a%', 'abc' NOT LIKE '%c', '' LIKE '%'
----
?column? | ?column? | ?column? | ?column? | ?column? | ?column? | ?column? | ?column?
t | t | f | t | f | t | f | t
SELECT 1

SELECT 'a' || 'b', 'a' || NULL, length('héllo'), lower('ABC'), upper('abc')
----
?column? | ?column? | length | lower | upper
ab | NULL | 5 | abc | ABC
SELECT 1

SELECT 'it''s', '', E'tab\there', 'back\slash'
----
?column? | ?column? | ?column? | ?column?
it's | '' | tab	here | back\slash
SELECT 1

SELECT '42'::int8, 42::text, 'true'::bool, 'f'::bool, 1.5::float8::int8, 2.5::float8::int8, true::text
----
int8 | text | bool | bool | int8 | int8 | text
42 | 42 | t | f | 2 | 2 | true
SELECT 1

SELECT CAST('7' AS INT8) + 1
----
?column?
8
SELECT 1

SELECT 1 + '2', '3' = 3
----
?column? | ?column?
3 | t
SELECT 1

SELECT 'x'::int8
----
ERROR 22P02

SELECT 1 + 'x'
----
ERROR 22P02

SELECT 1 / 0
----
ERROR 22012

SELECT 1 % 0
----
ERROR 22012

SELECT 9223372036854775807 + 1
----
ERROR 22003

SELECT -9223372036854775808
----
?column?
-9223372036854775808
SELECT 1

SELECT 1 + true
----
ERROR 42883

-- DucklingDB only
SELECT 'a' + 'b'
----
ERROR 42883

SELECT NOT 1
----
ERROR 42804

SELECT 1 WHERE 1
----
ERROR 42804

SELECT nosuchfunction(1)
----
ERROR 42883

SELECT nosuchcolumn
----
ERROR 42703

SELECT 1 AS one, 'x' AS "Two Words", 3 "three"
----
one | Two Words | three
1 | x | 3
SELECT 1

SELECT 1, 2 LIMIT 0
----
SELECT 0

SELECT 1 WHERE false
----
SELECT 0

-- DucklingDB only
SELECT
----
ERROR 42601

SELEC 1
----
ERROR 42601

-- nothing
----




----


;;
----




----


SELECT 1; SELECT 2
----
?column?
1
SELECT 1
?column?
2
SELECT 1

-- DucklingDB only
SELECT 1; SELECT 1 / 0; SELECT 2
----
ERROR 22012

VALUES (1, 'a'), (2, 'b')
----
column1 | column2
1 | a
2 | b
SELECT 2

VALUES (2, 'a'), (1, NULL) ORDER BY 1
----
column1 | column2
1 | NULL
2 | a
SELECT 2

VALUES (1), (2, 3)
----
ERROR 42601

-- DucklingDB only
SELECT CASE WHEN true THEN 1 END
----
ERROR 0A000

-- DucklingDB only
SELECT now()
----
ERROR 42883

-- DucklingDB only
SELECT (SELECT 1)
----
ERROR 0A000

-- DucklingDB only
SELECT 1 UNION SELECT 2
----
ERROR 0A000

-- DucklingDB only
WITH a AS (SELECT 1) SELECT * FROM a
----
ERROR 0A000

-- DucklingDB only
SELECT count(*) OVER () FROM (VALUES (1)) AS v
----
ERROR 0A000

-- DucklingDB only
SET application_name = 'x'
----
ERROR 0A000

-- DucklingDB only
SELECT 1.5
----
?column?
1.5
SELECT 1
