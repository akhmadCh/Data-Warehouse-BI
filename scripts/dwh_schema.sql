-- Dimension: Date
CREATE TABLE dim_date (
   date_key INT PRIMARY KEY,
   full_date DATE NOT NULL,
   day_of_week VARCHAR(10) NOT NULL,
   day_name VARCHAR(10) NOT NULL,
   day_of_month INT NOT NULL,
   month_number INT NOT NULL,
   month_name VARCHAR(20) NOT NULL,
   quarter INT NOT NULL,
   year INT NOT NULL,
   is_weekend BOOLEAN NOT NULL
);

-- Dimension: Product
CREATE TABLE dim_product (
   product_key INT PRIMARY KEY,
   product_id INT NOT NULL,
   product_name VARCHAR(255) NOT NULL,
   category VARCHAR(100),
   variant_name VARCHAR(100), -- Kolom baru dari diagram
   is_seasonal BOOLEAN
);

-- Dimension: Customer
CREATE TABLE dim_customer (
   customer_key INT PRIMARY KEY,
   customer_id INT NOT NULL,
   join_date DATE,
   customer_name VARCHAR(255),
   customer_type VARCHAR(50) -- Kolom baru dari diagram
);

-- Dimension: Employee
CREATE TABLE dim_employee (
   employee_key INT PRIMARY KEY,
   employee_id INT NOT NULL,
   first_name VARCHAR(100),
   last_name VARCHAR(100),
   full_name VARCHAR(255) NOT NULL,
   role VARCHAR(100)
);

-- Dimension: Payment
CREATE TABLE dim_payment (
   payment_key INT PRIMARY KEY,
   payment_method VARCHAR(50) NOT NULL,
   payment_type VARCHAR(50) -- Kolom baru dari diagram
);

-- Fact Table: Sales
CREATE TABLE fact_sales (
   transaction_key INT PRIMARY KEY,
   date_key INT NOT NULL REFERENCES dim_date(date_key),
   product_key INT NOT NULL REFERENCES dim_product(product_key),
   customer_key INT REFERENCES dim_customer(customer_key),
   employee_key INT NOT NULL REFERENCES dim_employee(employee_key),
   payment_key INT NOT NULL REFERENCES dim_payment(payment_key),
   
   transaction_id INT NOT NULL,
   quantity_sold INT NOT NULL,
   unit_price_at_sale REAL NOT NULL,
   line_item_amount REAL NOT NULL,
   total_discount_amount REAL
);