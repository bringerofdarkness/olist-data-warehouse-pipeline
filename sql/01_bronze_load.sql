-- Bronze layer: raw CSV tables (data loaded by run_pipeline.py)

CREATE TABLE IF NOT EXISTS bronze.raw_orders (
    order_id TEXT,
    customer_id TEXT,
    order_status TEXT,
    order_purchase_timestamp TEXT,
    order_approved_at TEXT,
    order_delivered_carrier_date TEXT,
    order_delivered_customer_date TEXT,
    order_estimated_delivery_date TEXT
);



CREATE TABLE IF NOT EXISTS bronze.raw_order_items (
    order_id TEXT,
    order_item_id TEXT,
    product_id TEXT,
    seller_id TEXT,
    shipping_limit_date TEXT,
    price TEXT,
    freight_value TEXT
);


CREATE TABLE IF NOT EXISTS bronze.raw_customers (
    customer_id TEXT,
    customer_unique_id TEXT,
    customer_zip_code_prefix TEXT,
    customer_city TEXT,
    customer_state TEXT
);



CREATE TABLE IF NOT EXISTS bronze.raw_products (
    product_id TEXT,
    product_category_name TEXT,
    product_name_length TEXT,
    product_description_length TEXT,
    product_photos_qty TEXT,
    product_weight_g TEXT,
    product_length_cm TEXT,
    product_height_cm TEXT,
    product_width_cm TEXT
);



CREATE TABLE IF NOT EXISTS bronze.raw_product_category_translation (
    product_category_name TEXT,
    product_category_name_english TEXT
);


CREATE TABLE IF NOT EXISTS bronze.raw_sellers (
    seller_id TEXT,
    seller_zip_code_prefix TEXT,
    seller_city TEXT,
    seller_state TEXT
);



CREATE TABLE IF NOT EXISTS bronze.raw_order_payments (
    order_id TEXT,
    payment_sequential TEXT,
    payment_type TEXT,
    payment_installments TEXT,
    payment_value TEXT
);
