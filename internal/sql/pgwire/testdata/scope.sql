CREATE TABLE users (id INT PRIMARY KEY, name TEXT, email TEXT)
----
CREATE TABLE

INSERT INTO users VALUES (1, 'alice', 'alice@example.com'), (2, 'bob', 'bob@example.com'), (3, 'carol', NULL)
----
INSERT 0 3

SELECT * FROM users WHERE id = 1
----
id | name | email
1 | alice | alice@example.com
SELECT 1

SELECT name FROM users WHERE id > 0 ORDER BY name LIMIT 10
----
name
alice
bob
carol
SELECT 3

BEGIN; INSERT INTO users VALUES (4, 'dave', NULL); INSERT INTO users VALUES (5, 'erin', NULL); COMMIT;
----
BEGIN
INSERT 0 1
INSERT 0 1
COMMIT

BEGIN; INSERT INTO users VALUES (6, 'frank', NULL); INSERT INTO users VALUES (1, 'again', NULL); COMMIT;
----
BEGIN
INSERT 0 1
ERROR 23505

ROLLBACK
----
ROLLBACK

SELECT id, name FROM users ORDER BY id
----
id | name
1 | alice
2 | bob
3 | carol
4 | dave
5 | erin
SELECT 5

SELECT count(*), count(email) FROM users
----
count | count
5 | 2
SELECT 1

UPDATE users SET email = name || '@example.com' WHERE email IS NULL
----
UPDATE 3

DELETE FROM users WHERE name LIKE 'e%'
----
DELETE 1

SELECT * FROM users ORDER BY id DESC
----
id | name | email
4 | dave | dave@example.com
3 | carol | carol@example.com
2 | bob | bob@example.com
1 | alice | alice@example.com
SELECT 4

DROP TABLE users
----
DROP TABLE

SELECT * FROM users
----
ERROR 42P01
