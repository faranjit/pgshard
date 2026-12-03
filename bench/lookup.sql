\set id 2 * random(1, 10000)
SELECT id FROM users WHERE id = :id;
