CREATE TABLE IF NOT EXISTS raw_orders (

    order_id VARCHAR(50) PRIMARY KEY,

    customer_id VARCHAR(50) NOT NULL,

    product_id VARCHAR(50) NOT NULL,

    quantity INT NOT NULL CHECK (quantity > 0),

    price NUMERIC(10,2) NOT NULL CHECK (price > 0),

    order_timestamp TIMESTAMP NOT NULL,

    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP

);


CREATE TABLE IF NOT EXISTS order_fact (

    order_id VARCHAR(50) PRIMARY KEY,

    customer_id VARCHAR(50) NOT NULL,

    product_id VARCHAR(50) NOT NULL,

    quantity INT NOT NULL CHECK (quantity > 0),

    price NUMERIC(10,2) NOT NULL CHECK (price > 0),

    total_amount NUMERIC(12,2) NOT NULL CHECK (total_amount > 0),

    order_timestamp TIMESTAMP NOT NULL,

    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP

);


CREATE TABLE IF NOT EXISTS failed_orders (

    id SERIAL PRIMARY KEY,

    raw_record JSONB NOT NULL,

    error_message TEXT NOT NULL,

    failed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP

);

CREATE INDEX IF NOT EXISTS idx_order_fact_customer_id
ON order_fact (customer_id);

CREATE INDEX IF NOT EXISTS idx_order_fact_product_id
ON order_fact (product_id);

CREATE INDEX IF NOT EXISTS idx_order_fact_processed_at
ON order_fact (processed_at);
