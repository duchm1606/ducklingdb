CREATE TABLE k (a INT8, b TEXT, c INT8, v TEXT, PRIMARY KEY (a, b, c))
----
CREATE TABLE

INSERT INTO k VALUES (1, 'a', 1, 'p'), (1, 'a', 2, 'q'), (1, 'ab', 1, 'r'), (1, '', 1, 's'), (2, 'a', 1, 't'), (-1, 'z', 5, 'u')
----
INSERT 0 6

SELECT * FROM k ORDER BY a, b, c
----
a | b | c | v
-1 | z | 5 | u
1 | '' | 1 | s
1 | a | 1 | p
1 | a | 2 | q
1 | ab | 1 | r
2 | a | 1 | t
SELECT 6

SELECT v FROM k WHERE a = 1 ORDER BY b, c
----
v
s
p
q
r
SELECT 4

SELECT v FROM k WHERE a = 1 AND b = 'a' ORDER BY c
----
v
p
q
SELECT 2

SELECT v FROM k WHERE a = 1 AND b = 'a' AND c = 2
----
v
q
SELECT 1

SELECT v FROM k WHERE a = 1 AND b > 'a' ORDER BY b, c
----
v
r
SELECT 1

SELECT v FROM k WHERE a = 1 AND b >= 'a' AND b <= 'ab' ORDER BY b, c
----
v
p
q
r
SELECT 3

SELECT v FROM k WHERE a = 1 AND b < 'ab' ORDER BY b, c
----
v
s
p
q
SELECT 3

SELECT v FROM k WHERE a >= 1 AND b = 'a' ORDER BY a, c
----
v
p
q
t
SELECT 3

SELECT v FROM k WHERE b = 'a' AND c = 1 ORDER BY a
----
v
p
t
SELECT 2

SELECT v FROM k WHERE a < 1
----
v
u
SELECT 1

SELECT a, b FROM k ORDER BY b, a, c
----
a | b
1 | ''
1 | a
1 | a
2 | a
1 | ab
-1 | z
SELECT 6

INSERT INTO k VALUES (1, 'a', 1, 'dup')
----
ERROR 23505

INSERT INTO k (a, b, v) VALUES (1, 'a', 'no c')
----
ERROR 23502

UPDATE k SET v = 'changed' WHERE a = 1 AND b = 'a'
----
UPDATE 2

UPDATE k SET c = c + 10 WHERE a = 1 AND b = 'a' AND c = 2
----
UPDATE 1

UPDATE k SET a = 2, b = 'a', c = 1 WHERE v = 'r'
----
ERROR 23505

UPDATE k SET a = NULL WHERE a = 2
----
ERROR 23502

DELETE FROM k WHERE a = 1 AND b = ''
----
DELETE 1

SELECT * FROM k ORDER BY a, b, c
----
a | b | c | v
-1 | z | 5 | u
1 | a | 1 | changed
1 | a | 12 | changed
1 | ab | 1 | r
2 | a | 1 | t
SELECT 5

-- DucklingDB only
BEGIN; UPDATE k SET a = a + 1; SELECT * FROM k; ROLLBACK
----
BEGIN
UPDATE 5
a | b | c | v
0 | z | 5 | u
2 | a | 1 | changed
2 | a | 12 | changed
2 | ab | 1 | r
3 | a | 1 | t
SELECT 5
ROLLBACK

SELECT * FROM k WHERE v = 'u'
----
a | b | c | v
-1 | z | 5 | u
SELECT 1

DROP TABLE k
----
DROP TABLE

CREATE TABLE s (k TEXT PRIMARY KEY)
----
CREATE TABLE

INSERT INTO s VALUES ('b'), ('a'), (''), ('ab'), ('B'), ('é'), ('zz')
----
INSERT 0 7

SELECT k FROM s ORDER BY k
----
k
''
B
a
ab
b
zz
é
SELECT 7

SELECT k FROM s WHERE k >= 'ab' AND k < 'zz' ORDER BY k
----
k
ab
b
SELECT 2

DROP TABLE s
----
DROP TABLE
