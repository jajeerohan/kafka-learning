CREATE TABLE customer (
    id BIGINT PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    balance BIGINT NOT NULL
);
ALTER TABLE customer REPLICA IDENTITY FULL;
INSERT INTO customer VALUES
    (101, 'Rahul', 50000),
    (102, 'Amit', 20000),
    (103, 'Vijay', 75000);
