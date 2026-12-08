-- Run only after Debezium is streaming. First run on fresh lab.
-- Expected: two qualifying updates (5000 and 8000) in each output topic.
UPDATE customer SET balance = 5000 WHERE id = 101;
UPDATE customer SET balance = 25000 WHERE id = 101;
UPDATE customer SET balance = 10000 WHERE id = 101;
INSERT INTO customer VALUES (104, 'Neha', 5000);
UPDATE customer SET balance = 8000 WHERE id = 104;
DELETE FROM customer WHERE id = 104;
-- Rollback: no committed CDC change should be emitted for this update.
BEGIN;
UPDATE customer SET balance = 1000 WHERE id = 102;
ROLLBACK;
