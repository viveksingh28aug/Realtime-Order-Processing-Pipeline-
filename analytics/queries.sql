-- =====================================================
-- REAL-TIME ORDER PROCESSING PIPELINE
-- Analytics Queries
-- =====================================================

--------------------------------------------------------
-- 1. Total Orders
--------------------------------------------------------

SELECT COUNT(*) AS total_orders
FROM raw_orders;


--------------------------------------------------------
-- 2. Total Revenue
--------------------------------------------------------

SELECT
    ROUND(SUM(total_amount),2) AS total_revenue
FROM order_fact;


--------------------------------------------------------
-- 3. Average Order Value
--------------------------------------------------------

SELECT
    ROUND(AVG(total_amount),2) AS average_order_value
FROM order_fact;


--------------------------------------------------------
-- 4. Top 10 Customers by Revenue
--------------------------------------------------------

SELECT
    customer_id,
    ROUND(SUM(total_amount),2) AS revenue
FROM order_fact
GROUP BY customer_id
ORDER BY revenue DESC
LIMIT 10;


--------------------------------------------------------
-- 5. Top 10 Selling Products
--------------------------------------------------------

SELECT
    product_id,
    SUM(quantity) AS total_quantity
FROM order_fact
GROUP BY product_id
ORDER BY total_quantity DESC
LIMIT 10;


--------------------------------------------------------
-- 6. Orders Per Customer
--------------------------------------------------------

SELECT
    customer_id,
    COUNT(order_id) AS total_orders
FROM order_fact
GROUP BY customer_id
ORDER BY total_orders DESC;


--------------------------------------------------------
-- 7. Product Revenue
--------------------------------------------------------

SELECT
    product_id,
    ROUND(SUM(total_amount),2) AS revenue
FROM order_fact
GROUP BY product_id
ORDER BY revenue DESC;


--------------------------------------------------------
-- 8. Average Product Price
--------------------------------------------------------

SELECT
    product_id,
    ROUND(AVG(price),2) AS average_price
FROM order_fact
GROUP BY product_id
ORDER BY average_price DESC;


--------------------------------------------------------
-- 9. Invalid Records
--------------------------------------------------------

SELECT COUNT(*) AS invalid_records
FROM failed_orders;


--------------------------------------------------------
-- 10. Processing Summary
--------------------------------------------------------

SELECT
    (SELECT COUNT(*) FROM raw_orders) AS raw_orders,
    (SELECT COUNT(*) FROM order_fact) AS transformed_orders,
    (SELECT COUNT(*) FROM failed_orders) AS failed_orders;