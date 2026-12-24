CREATE TABLE dim_product (product_id INT PRIMARY KEY, product_name TEXT, category TEXT, price NUMERIC(10,2));
CREATE TABLE dim_customer (customer_id INT PRIMARY KEY, customer_name TEXT, city TEXT);
CREATE TABLE dim_date (date_id DATE PRIMARY KEY, day INT, month INT, year INT);
CREATE TABLE fact_sales (
  sale_id TEXT PRIMARY KEY,
  sold_at TIMESTAMPTZ,
  date_id DATE REFERENCES dim_date,
  customer_id INT REFERENCES dim_customer,
  product_id INT REFERENCES dim_product,
  quantity INT,
  amount NUMERIC(12,2)
);

INSERT INTO dim_product VALUES
 (1,'Laptop','Electronics',120000),(2,'Phone','Electronics',60000),
 (3,'Headphones','Accessories',5000),(4,'Keyboard','Accessories',3500),
 (5,'Backpack','Bags',2500),(6,'Notebook','Stationery',300);
INSERT INTO dim_customer
 SELECT i, 'Customer ' || i, (ARRAY['Karachi','Lahore','Islamabad'])[1 + i % 3]
 FROM generate_series(1,50) i;
INSERT INTO dim_date
 SELECT d::date, EXTRACT(DAY FROM d), EXTRACT(MONTH FROM d), EXTRACT(YEAR FROM d)
 FROM generate_series('2026-01-01'::date, '2028-12-31'::date, INTERVAL '1 day') d;