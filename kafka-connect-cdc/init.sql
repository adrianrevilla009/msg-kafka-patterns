CREATE TABLE orders (
  id     SERIAL PRIMARY KEY,
  sku    TEXT NOT NULL,
  amount NUMERIC(10, 2) NOT NULL
);
INSERT INTO orders (sku, amount) VALUES ('book', 12.50), ('pen', 1.20);
