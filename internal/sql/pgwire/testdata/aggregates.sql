CREATE TABLE s (id INT8 PRIMARY KEY, city TEXT, qty INT8, price FLOAT8)
----
CREATE TABLE

SELECT count(*), count(qty), sum(qty), min(qty), max(city), avg(price) FROM s
----
count | count | sum | min | max | avg
0 | 0 | NULL | NULL | NULL | NULL
SELECT 1

SELECT city, count(*) FROM s GROUP BY city
----
SELECT 0

INSERT INTO s VALUES (1, 'hue', 5, 1.5), (2, 'hanoi', 3, 2.5), (3, 'hue', NULL, 0.5), (4, 'hanoi', 3, NULL), (5, NULL, 1, 1), (6, NULL, 2, 4)
----
INSERT 0 6

SELECT count(*), count(qty), sum(qty), min(qty), max(qty), sum(price), avg(price) FROM s
----
count | count | sum | min | max | sum | avg
6 | 5 | 14 | 1 | 5 | 9.5 | 1.9
SELECT 1

SELECT min(city), max(city) FROM s
----
min | max
hanoi | hue
SELECT 1

SELECT count(DISTINCT qty), sum(DISTINCT qty), count(DISTINCT city) FROM s
----
count | sum | count
4 | 11 | 2
SELECT 1

SELECT city, count(*), sum(qty) FROM s GROUP BY city ORDER BY city
----
city | count | sum
hanoi | 2 | 6
hue | 2 | 5
NULL | 2 | 3
SELECT 3

SELECT city, count(*) AS n FROM s GROUP BY 1 ORDER BY n DESC, city
----
city | n
hanoi | 2
hue | 2
NULL | 2
SELECT 3

SELECT city AS c, sum(qty) FROM s GROUP BY c ORDER BY c NULLS FIRST
----
c | sum
NULL | 3
hanoi | 6
hue | 5
SELECT 3

SELECT city, sum(qty) FROM s GROUP BY city HAVING sum(qty) > 3 ORDER BY sum(qty)
----
city | sum
hue | 5
hanoi | 6
SELECT 2

SELECT city FROM s GROUP BY city ORDER BY max(price)
----
city
hue
hanoi
NULL
SELECT 3

SELECT qty % 2, count(*) FROM s GROUP BY qty % 2 ORDER BY 1
----
?column? | count
0 | 1
1 | 4
NULL | 1
SELECT 3

SELECT sum(qty * 2) + 1 FROM s WHERE city = 'hue'
----
?column?
11
SELECT 1

SELECT city, qty FROM s GROUP BY city
----
ERROR 42803

SELECT city, count(*) FROM s
----
ERROR 42803

SELECT count(*) FROM s HAVING count(*) > 100
----
SELECT 0

SELECT count(*) FROM s WHERE count(*) > 1
----
ERROR 42803

SELECT sum(count(*)) FROM s
----
ERROR 42803

SELECT sum(city) FROM s
----
ERROR 42883

SELECT city FROM s GROUP BY 5
----
ERROR 42P10

SELECT count(*) FROM s WHERE false
----
count
0
SELECT 1

SELECT city, count(*) FROM s WHERE false GROUP BY city
----
SELECT 0

SELECT DISTINCT count(*) FROM s GROUP BY city
----
count
2
SELECT 1

SELECT count(*) FROM s LIMIT 0
----
SELECT 0

-- DucklingDB only
SELECT avg(qty) FROM s
----
avg
2.8
SELECT 1

DROP TABLE s
----
DROP TABLE
