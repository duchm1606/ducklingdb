CREATE TABLE u (id INT8 PRIMARY KEY, name TEXT, boss INT8)
----
CREATE TABLE

CREATE TABLE o (id INT8 PRIMARY KEY, uid INT8, item TEXT)
----
CREATE TABLE

INSERT INTO u VALUES (1, 'ann', NULL), (2, 'bob', 1), (3, 'cid', 1), (4, 'dan', 9)
----
INSERT 0 4

INSERT INTO o VALUES (10, 1, 'pen'), (11, 1, 'ink'), (12, 2, 'cap'), (13, NULL, 'hat'), (14, 7, 'bag')
----
INSERT 0 5

SELECT u.name, o.item FROM u JOIN o ON u.id = o.uid ORDER BY o.id
----
name | item
ann | pen
ann | ink
bob | cap
SELECT 3

SELECT u.name, o.item FROM u, o WHERE u.id = o.uid ORDER BY o.id
----
name | item
ann | pen
ann | ink
bob | cap
SELECT 3

SELECT u.name, o.item FROM u LEFT JOIN o ON u.id = o.uid ORDER BY u.id, o.id
----
name | item
ann | pen
ann | ink
bob | cap
cid | NULL
dan | NULL
SELECT 5

SELECT u.name, o.item FROM u RIGHT JOIN o ON u.id = o.uid ORDER BY o.id
----
name | item
ann | pen
ann | ink
bob | cap
NULL | hat
NULL | bag
SELECT 5

SELECT u.name, o.item FROM u FULL JOIN o ON u.id = o.uid ORDER BY u.id, o.id
----
name | item
ann | pen
ann | ink
bob | cap
cid | NULL
dan | NULL
NULL | hat
NULL | bag
SELECT 7

SELECT count(*) FROM u CROSS JOIN o
----
count
20
SELECT 1

SELECT u.name, o.item FROM u LEFT JOIN o ON u.id = o.uid AND o.item = 'ink' ORDER BY u.id
----
name | item
ann | ink
bob | NULL
cid | NULL
dan | NULL
SELECT 4

SELECT u.name, o.item FROM u LEFT JOIN o ON u.id = o.uid AND u.id = 1 ORDER BY u.id, o.id
----
name | item
ann | pen
ann | ink
bob | NULL
cid | NULL
dan | NULL
SELECT 5

SELECT u.name, o.item FROM u LEFT JOIN o ON u.id = o.uid WHERE o.id IS NULL ORDER BY u.id
----
name | item
cid | NULL
dan | NULL
SELECT 2

SELECT u.name, o.item FROM u LEFT JOIN o ON u.id = o.uid WHERE o.id > 10 ORDER BY o.id
----
name | item
ann | ink
bob | cap
SELECT 2

SELECT u.name, o.item FROM u LEFT JOIN o ON u.id = o.uid WHERE u.id = 1 ORDER BY o.id
----
name | item
ann | pen
ann | ink
SELECT 2

SELECT u.name, o.item FROM u RIGHT JOIN o ON u.id = o.uid AND o.id = 10 ORDER BY o.id
----
name | item
ann | pen
NULL | ink
NULL | cap
NULL | hat
NULL | bag
SELECT 5

SELECT u.name, o.item FROM u RIGHT JOIN o ON u.id = o.uid AND u.id = 2 ORDER BY o.id
----
name | item
NULL | pen
NULL | ink
bob | cap
NULL | hat
NULL | bag
SELECT 5

SELECT u.name, o.item FROM u FULL JOIN o ON u.id = o.uid AND o.id = 10 WHERE u.id = 1 OR o.id = 14 ORDER BY o.id
----
name | item
ann | pen
NULL | bag
SELECT 2

SELECT u.name, o.item FROM u FULL JOIN o ON u.id = o.uid WHERE u.id = 1 ORDER BY o.id
----
name | item
ann | pen
ann | ink
SELECT 2

SELECT a.name, b.name FROM u a JOIN u b ON a.boss = b.id ORDER BY a.id
----
name | name
bob | ann
cid | ann
SELECT 2

SELECT a.name, b.name FROM u a LEFT JOIN u b ON a.boss = b.id ORDER BY a.id
----
name | name
ann | NULL
bob | ann
cid | ann
dan | NULL
SELECT 4

SELECT a.name, b.name FROM u a JOIN u b ON a.id < b.id ORDER BY a.id, b.id
----
name | name
ann | bob
ann | cid
ann | dan
bob | cid
bob | dan
cid | dan
SELECT 6

SELECT * FROM u JOIN o ON u.id = o.uid ORDER BY o.id LIMIT 1
----
id | name | boss | id | uid | item
1 | ann | NULL | 10 | 1 | pen
SELECT 1

SELECT o.* FROM u JOIN o ON u.id = o.uid ORDER BY o.id LIMIT 1
----
id | uid | item
10 | 1 | pen
SELECT 1

SELECT id FROM u JOIN o ON u.id = o.uid
----
ERROR 42702

SELECT * FROM u JOIN u ON true
----
ERROR 42712

SELECT * FROM u JOIN o ON u.id
----
ERROR 42804

SELECT * FROM u JOIN o USING (id)
----
SELECT 0

SELECT id, name, item FROM u LEFT JOIN o USING (id) ORDER BY id
----
id | name | item
1 | ann | NULL
2 | bob | NULL
3 | cid | NULL
4 | dan | NULL
SELECT 4

SELECT * FROM (SELECT 1 AS k, 'l' AS l) a JOIN (SELECT 1 AS k, 'r' AS r) b USING (k)
----
k | l | r
1 | l | r
SELECT 1

SELECT * FROM u JOIN o USING (nosuch)
----
ERROR 42703

SELECT u.name, o.item, b.name FROM u JOIN o ON u.id = o.uid LEFT JOIN u b ON u.boss = b.id ORDER BY o.id
----
name | item | name
ann | pen | NULL
ann | ink | NULL
bob | cap | ann
SELECT 3

SELECT u.name, x.item FROM u LEFT JOIN (o AS x JOIN u AS y ON x.uid = y.id) ON u.id = x.uid ORDER BY u.id, x.id
----
name | item
ann | pen
ann | ink
bob | cap
cid | NULL
dan | NULL
SELECT 5

SELECT u.name, x.n FROM u JOIN (SELECT uid, count(*) AS n FROM o GROUP BY uid) AS x ON x.uid = u.id ORDER BY u.id
----
name | n
ann | 2
bob | 1
SELECT 2

DROP TABLE u, o
----
DROP TABLE
