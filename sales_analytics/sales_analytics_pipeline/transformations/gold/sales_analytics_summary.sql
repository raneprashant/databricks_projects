create or refresh materialized view sales_analytics.gold.sales_analytics_summary as
SELECT  s3_city.city_name, 
        s3_product.product_name, 
        s3_customer.first_name, s3_customer.last_name, 
        s3_sales.sale_ts,
        s3_sales.amount, 
        s3_sales.quantity  
FROM sales_analytics.silver.raw_sales as s3_sales
JOIN sales_analytics.silver.customers as s3_customer on s3_sales.customer_id = s3_customer.customer_id
JOIN sales_analytics.silver.product as s3_product on s3_sales.product_id = s3_product.product_id
JOIN sales_analytics.silver.city as s3_city on s3_sales.city_id = s3_city.city_id
WHERE 1=1
;

Create or replace materialized view sales_analytics.gold.top_product_by_city as
  SELECT city_name, product_name,
         SUM(amount*quantity) AS sale_amount,
         RANK() OVER (PARTITION BY city_name ORDER BY SUM(amount*quantity) DESC) AS sale_amount_rank
  FROM sales_analytics.gold.sales_analytics_summary
  WHERE 1=1
  GROUP BY city_name, product_name
  QUALIFY sale_amount_rank = 1
;