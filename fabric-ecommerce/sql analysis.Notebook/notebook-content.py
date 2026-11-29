# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "321a0363-533a-4f11-bca3-59abdcd75543",
# META       "default_lakehouse_name": "LH_ECOM_GOLD",
# META       "default_lakehouse_workspace_id": "3d54f54d-a16f-448e-b0b6-ece20f776ebe",
# META       "known_lakehouses": [
# META         {
# META           "id": "321a0363-533a-4f11-bca3-59abdcd75543"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "feeb650e-934e-4b02-9d3d-17c24b8848d8",
# META       "known_warehouses": [
# META         {
# META           "id": "feeb650e-934e-4b02-9d3d-17c24b8848d8",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

gold_tables = [
    "delivery_event_summary",
    "dim_brand",
    "dim_category",
    "dim_customer",
    "dim_date",
    "dim_location",
    "dim_product",
    "dim_promotion",
    "dim_seller",
    "fact_delivery",
    "fact_inventory",
    "fact_payment",
    "fact_refund",
    "fact_returns",
    "fact_sales"
]

for table in gold_tables:
    print("=" * 80)
    print(f"TABLE: {table}")
    
    df = spark.table(f"LH_ECOM_GOLD.dbo.{table}")
    df.printSchema()
    
    print()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT
# MAGIC     b.BRAND_NAME,
# MAGIC     SUM(fs.QUANTITY) AS TOTAL_UNITS_SOLD,
# MAGIC     SUM(fs.LINE_VALUE) AS TOTAL_REVENUE,
# MAGIC     RANK() OVER (
# MAGIC         ORDER BY SUM(fs.LINE_VALUE) DESC
# MAGIC     ) AS REVENUE_RANK
# MAGIC 
# MAGIC FROM fact_sales fs
# MAGIC INNER JOIN dim_product p
# MAGIC     ON fs.PRODUCT_KE Y = p.PRODUCT_KEY
# MAGIC INNER JOIN dim_brand b
# MAGIC     ON b.BRAND_ID = p.BRAND_ID
# MAGIC GROUP BY
# MAGIC     b.BRAND_NAME
# MAGIC ORDER BY
# MAGIC     TOTAL_REVENUE DESC;


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC WITH MONTHLY_SALES AS
# MAGIC (
# MAGIC     SELECT
# MAGIC         d.YEAR,
# MAGIC         d.MONTH_NUMBER,
# MAGIC         d.MONTH_NAME,
# MAGIC 
# MAGIC         COUNT(DISTINCT fs.SALES_ORDER_ID) AS TOTAL_ORDERS,
# MAGIC 
# MAGIC         SUM(fs.QUANTITY) AS TOTAL_UNITS_SOLD,
# MAGIC 
# MAGIC         SUM(fs.LINE_VALUE) AS TOTAL_REVENUE
# MAGIC 
# MAGIC     FROM fact_sales fs
# MAGIC 
# MAGIC     INNER JOIN dim_date d
# MAGIC         ON fs.ORDER_DATE_KEY = d.DATE_KEY
# MAGIC 
# MAGIC     GROUP BY
# MAGIC         d.YEAR,
# MAGIC         d.MONTH_NUMBER,
# MAGIC         d.MONTH_NAME
# MAGIC ),
# MAGIC 
# MAGIC SALES_GROWTH AS
# MAGIC (
# MAGIC     SELECT
# MAGIC         YEAR,
# MAGIC         MONTH_NUMBER,
# MAGIC         MONTH_NAME,
# MAGIC         TOTAL_ORDERS,
# MAGIC         TOTAL_UNITS_SOLD,
# MAGIC         TOTAL_REVENUE,
# MAGIC 
# MAGIC         LAG(TOTAL_REVENUE) OVER (
# MAGIC             ORDER BY YEAR, MONTH_NUMBER
# MAGIC         ) AS PREVIOUS_MONTH_REVENUE
# MAGIC 
# MAGIC     FROM MONTHLY_SALES
# MAGIC )
# MAGIC 
# MAGIC SELECT
# MAGIC     YEAR,
# MAGIC     MONTH_NUMBER,
# MAGIC     MONTH_NAME,
# MAGIC     TOTAL_ORDERS,
# MAGIC     TOTAL_UNITS_SOLD,
# MAGIC     TOTAL_REVENUE,
# MAGIC     PREVIOUS_MONTH_REVENUE,
# MAGIC 
# MAGIC     ROUND(
# MAGIC         (TOTAL_REVENUE - PREVIOUS_MONTH_REVENUE)
# MAGIC         * 100.0 / NULLIF(PREVIOUS_MONTH_REVENUE, 0),
# MAGIC         2
# MAGIC     ) AS REVENUE_GROWTH_PERCENT
# MAGIC 
# MAGIC FROM SALES_GROWTH
# MAGIC 
# MAGIC ORDER BY
# MAGIC     YEAR,
# MAGIC     MONTH_NUMBER;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC WITH CATEGORY_SALES AS
# MAGIC (
# MAGIC     SELECT
# MAGIC         c.CATEGORY_NAME,
# MAGIC 
# MAGIC         SUM(fs.QUANTITY) AS TOTAL_UNITS_SOLD,
# MAGIC 
# MAGIC         SUM(fs.LINE_VALUE) AS TOTAL_REVENUE
# MAGIC 
# MAGIC     FROM fact_sales fs
# MAGIC 
# MAGIC     INNER JOIN dim_product p
# MAGIC         ON fs.PRODUCT_KEY = p.PRODUCT_KEY
# MAGIC 
# MAGIC     INNER JOIN dim_category c
# MAGIC         ON p.CATEGORY_ID = c.CATEGORY_ID
# MAGIC 
# MAGIC     GROUP BY
# MAGIC         c.CATEGORY_NAME
# MAGIC )
# MAGIC 
# MAGIC SELECT
# MAGIC     CATEGORY_NAME,
# MAGIC     TOTAL_UNITS_SOLD,
# MAGIC     TOTAL_REVENUE,
# MAGIC 
# MAGIC     ROUND(
# MAGIC         TOTAL_REVENUE * 100.0 /
# MAGIC         SUM(TOTAL_REVENUE) OVER (),
# MAGIC         2
# MAGIC     ) AS REVENUE_CONTRIBUTION_PERCENT,
# MAGIC 
# MAGIC     RANK() OVER (
# MAGIC         ORDER BY TOTAL_REVENUE DESC
# MAGIC     ) AS REVENUE_RANK
# MAGIC 
# MAGIC FROM CATEGORY_SALES
# MAGIC 
# MAGIC ORDER BY
# MAGIC     TOTAL_REVENUE DESC;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC WITH BRAND_SALES AS
# MAGIC (
# MAGIC     SELECT
# MAGIC         b.BRAND_NAME,
# MAGIC 
# MAGIC         SUM(fs.QUANTITY) AS TOTAL_UNITS_SOLD,
# MAGIC 
# MAGIC         SUM(fs.LINE_VALUE) AS TOTAL_REVENUE,
# MAGIC 
# MAGIC         AVG(fs.UNIT_PRICE) AS AVG_SELLING_PRICE
# MAGIC 
# MAGIC     FROM fact_sales fs
# MAGIC 
# MAGIC     INNER JOIN dim_product p
# MAGIC         ON fs.PRODUCT_KEY = p.PRODUCT_KEY
# MAGIC 
# MAGIC     INNER JOIN dim_brand b
# MAGIC         ON p.BRAND_ID = b.BRAND_ID
# MAGIC 
# MAGIC     GROUP BY
# MAGIC         b.BRAND_NAME
# MAGIC )
# MAGIC 
# MAGIC SELECT
# MAGIC     BRAND_NAME,
# MAGIC     TOTAL_UNITS_SOLD,
# MAGIC     TOTAL_REVENUE,
# MAGIC 
# MAGIC     ROUND(AVG_SELLING_PRICE, 2) AS AVG_SELLING_PRICE,
# MAGIC 
# MAGIC     RANK() OVER (
# MAGIC         ORDER BY TOTAL_REVENUE DESC
# MAGIC     ) AS REVENUE_RANK
# MAGIC 
# MAGIC FROM BRAND_SALES
# MAGIC 
# MAGIC ORDER BY
# MAGIC     TOTAL_REVENUE DESC;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC WITH CUSTOMER_SALES AS(
# MAGIC     SELECT
# MAGIC         c.SHOPPER_ID,
# MAGIC         CONCAT(c.FIRST_NAME,' ',c.LAST_NAME) AS FULL_NAME,
# MAGIC         COUNT(fs.SALES_ORDER_ID) AS TOTAL_ORDERS,
# MAGIC         SUM(fs.LINE_VALUE) AS TOTAL_REVENUE
# MAGIC     FROM fact_sales fs
# MAGIC     INNER JOIN dim_customer c
# MAGIC     ON fs.CUSTOMER_KEY = c.CUSTOMER_KEY
# MAGIC     GROUP BY
# MAGIC     c.SHOPPER_ID,FULL_NAME
# MAGIC )
# MAGIC 
# MAGIC SELECT
# MAGIC     SHOPPER_ID,
# MAGIC     FULL_NAME,
# MAGIC     TOTAL_ORDERS,
# MAGIC     TOTAL_REVENUE,
# MAGIC     ROUND(
# MAGIC         TOTAL_REVENUE/NULLIF(TOTAL_ORDERS,0),2
# MAGIC     )AS AVERAGE_ORDER_VALUE,
# MAGIC     RANK() OVER(
# MAGIC         ORDER BY TOTAL_REVENUE DESC
# MAGIC     ) AS CUSTOMER_RANK
# MAGIC FROM CUSTOMER_SALES 
# MAGIC ORDER BY TOTAL_REVENUE DESC
# MAGIC LIMIT 10;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT
# MAGIC     D.YEAR,
# MAGIC     D.MONTH_NAME,
# MAGIC 
# MAGIC     COUNT(DISTINCT FS.SALES_ORDER_ID) AS TOTAL_ORDERS,
# MAGIC 
# MAGIC     SUM(FS.LINE_VALUE) AS TOTAL_REVENUE,
# MAGIC 
# MAGIC     ROUND(
# MAGIC         SUM(FS.LINE_VALUE) /
# MAGIC         NULLIF(COUNT(DISTINCT FS.SALES_ORDER_ID), 0),
# MAGIC         2
# MAGIC     ) AS AVERAGE_ORDER_VALUE
# MAGIC 
# MAGIC FROM fact_sales FS
# MAGIC 
# MAGIC INNER JOIN dim_date D
# MAGIC     ON FS.ORDER_DATE_KEY = D.DATE_KEY
# MAGIC 
# MAGIC 
# MAGIC GROUP BY
# MAGIC     D.YEAR,
# MAGIC     D.MONTH_NAME
# MAGIC 
# MAGIC ORDER BY
# MAGIC     D.YEAR

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
