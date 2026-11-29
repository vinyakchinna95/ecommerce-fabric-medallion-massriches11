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
# META         },
# META         {
# META           "id": "6fb43e89-38c6-4817-b6ef-1ae2936c86f3"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "feeb650e-934e-4b02-9d3d-17c24b8848d8",
# META       "known_warehouses": [
# META         {
# META           "id": "feeb650e-934e-4b02-9d3d-17c24b8848d8",
# META           "type": "Lakewarehouse"
# META         },
# META         {
# META           "id": "04f62bd2-9883-476b-bb60-35994c3cdc0a",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE LH_ECOM_GOLD.dbo.fact_sales
# MAGIC AS
# MAGIC SELECT
# MAGIC     sol.ORDER_LINE_ID,
# MAGIC     sol.SALES_ORDER_ID,
# MAGIC     dc.CUSTOMER_KEY,
# MAGIC     dp.PRODUCT_KEY,
# MAGIC     ds.SELLER_KEY,
# MAGIC     dd.DATE_KEY AS ORDER_DATE_KEY,
# MAGIC     sol.QUANTITY,
# MAGIC     sol.UNIT_PRICE,
# MAGIC     CAST(sol.DISCOUNT_VALUE AS DECIMAL(18,2)) AS DISCOUNT_VALUE,
# MAGIC     CAST(sol.TAX_VALUE AS DECIMAL(18,2)) AS TAX_VALUE,
# MAGIC     CAST(sol.LINE_VALUE AS DECIMAL(18,2)) AS LINE_VALUE
# MAGIC FROM LH_ECOM_SILVER.dbo.silver_sales_order_line AS sol
# MAGIC LEFT JOIN LH_ECOM_SILVER.dbo.silver_sales_order AS so
# MAGIC     ON sol.SALES_ORDER_ID = so.SALES_ORDER_ID
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_customer AS dc
# MAGIC     ON so.SHOPPER_ID = dc.SHOPPER_ID
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_product AS dp
# MAGIC     ON sol.PRODUCT_ID = dp.PRODUCT_ID
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_seller AS ds
# MAGIC     ON sol.SELLER_ID = ds.SELLER_ID
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_date AS dd
# MAGIC     ON CAST(so.ORDER_DATE AS DATE) = dd.DATE_VALUE;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE LH_ECOM_GOLD.dbo.fact_payment
# MAGIC AS
# MAGIC SELECT
# MAGIC     p.PAYMENT_ID,
# MAGIC     p.SALES_ORDER_ID,
# MAGIC     dc.CUSTOMER_KEY,
# MAGIC     dd.DATE_KEY AS PAYMENT_DATE_KEY,
# MAGIC     CAST(p.PAYMENT_AMOUNT AS DECIMAL(18,2)) AS PAYMENT_AMOUNT
# MAGIC FROM LH_ECOM_SILVER.dbo.silver_payment_transaction AS p
# MAGIC LEFT JOIN LH_ECOM_SILVER.dbo.silver_sales_order AS so
# MAGIC     ON p.SALES_ORDER_ID = so.SALES_ORDER_ID
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_customer AS dc
# MAGIC     ON so.SHOPPER_ID = dc.SHOPPER_ID
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_date AS dd
# MAGIC     ON CAST(p.PAYMENT_DATE AS DATE) = dd.DATE_VALUE;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE LH_ECOM_GOLD.dbo.fact_refund
# MAGIC AS
# MAGIC SELECT
# MAGIC     r.REFUND_ID,
# MAGIC     r.PAYMENT_ID,
# MAGIC     r.SALES_ORDER_ID,
# MAGIC     dc.CUSTOMER_KEY,
# MAGIC     dd.DATE_KEY AS REFUND_DATE_KEY,
# MAGIC     CAST(r.REFUND_AMOUNT AS DECIMAL(18,2)) AS REFUND_AMOUNT
# MAGIC FROM LH_ECOM_SILVER.dbo.silver_refund_transaction AS r
# MAGIC LEFT JOIN LH_ECOM_SILVER.dbo.silver_payment_transaction AS p
# MAGIC     ON r.PAYMENT_ID = p.PAYMENT_ID
# MAGIC LEFT JOIN LH_ECOM_SILVER.dbo.silver_sales_order AS so
# MAGIC     ON r.SALES_ORDER_ID = so.SALES_ORDER_ID
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_customer AS dc
# MAGIC     ON so.SHOPPER_ID = dc.SHOPPER_ID
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_date AS dd
# MAGIC     ON CAST(r.REFUND_DATE AS DATE) = dd.DATE_VALUE;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE LH_ECOM_GOLD.dbo.fact_inventory
# MAGIC AS
# MAGIC SELECT
# MAGIC     s.STOCK_ID,
# MAGIC     dp.PRODUCT_KEY,
# MAGIC     s.STORAGE_SITE_ID,
# MAGIC     dd.DATE_KEY AS SNAPSHOT_DATE_KEY,
# MAGIC     s.AVAILABLE_UNITS,
# MAGIC     s.RESERVED_UNITS,
# MAGIC     s.DAMAGED_UNITS,
# MAGIC     s.REORDER_LEVEL
# MAGIC FROM LH_ECOM_SILVER.dbo.silver_stock_balance AS s
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_product AS dp
# MAGIC     ON s.PRODUCT_ID = dp.PRODUCT_ID
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_date AS dd
# MAGIC     ON CAST(s.UPDATED_AT AS DATE) = dd.DATE_VALUE;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE LH_ECOM_GOLD.dbo.delivery_event_summary
# MAGIC AS
# MAGIC SELECT
# MAGIC     PACKAGE_ID,
# MAGIC     COUNT(EVENT_ID) AS EVENT_COUNT
# MAGIC FROM LH_ECOM_SILVER.dbo.silver_delivery_event
# MAGIC GROUP BY PACKAGE_ID;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE LH_ECOM_GOLD.dbo.fact_delivery
# MAGIC AS
# MAGIC SELECT
# MAGIC     p.PACKAGE_ID,
# MAGIC     p.SALES_ORDER_ID,
# MAGIC     dc.CUSTOMER_KEY,
# MAGIC     dd.DATE_KEY AS DISPATCH_DATE_KEY,
# MAGIC     DATEDIFF(
# MAGIC         p.DELIVERED_DATE,
# MAGIC         p.DISPATCH_DATE
# MAGIC     ) AS DELIVERY_DAYS,
# MAGIC     DATEDIFF(
# MAGIC         p.DELIVERED_DATE,
# MAGIC         p.ESTIMATED_ARRIVAL
# MAGIC     ) AS DELIVERY_DELAY_DAYS,
# MAGIC     des.EVENT_COUNT
# MAGIC FROM LH_ECOM_SILVER.dbo.silver_delivery_package AS p
# MAGIC LEFT JOIN LH_ECOM_SILVER.dbo.silver_sales_order AS so
# MAGIC     ON p.SALES_ORDER_ID = so.SALES_ORDER_ID
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_customer AS dc
# MAGIC     ON so.SHOPPER_ID = dc.SHOPPER_ID
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_date AS dd
# MAGIC     ON CAST(p.DISPATCH_DATE AS DATE) = dd.DATE_VALUE
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.delivery_event_summary AS des
# MAGIC     ON p.PACKAGE_ID = des.PACKAGE_ID;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE TABLE LH_ECOM_GOLD.dbo.fact_returns
# MAGIC AS
# MAGIC SELECT
# MAGIC     r.RETURN_ID,
# MAGIC     r.SALES_ORDER_ID,
# MAGIC     r.ORDER_LINE_ID,
# MAGIC     dc.CUSTOMER_KEY,
# MAGIC     dp.PRODUCT_KEY,
# MAGIC     dd.DATE_KEY AS REQUEST_DATE_KEY,
# MAGIC     CAST(r.REFUND_AMOUNT AS DECIMAL(18,2)) AS REFUND_AMOUNT,
# MAGIC     1 AS RETURN_COUNT
# MAGIC FROM LH_ECOM_SILVER.dbo.silver_return_request AS r
# MAGIC LEFT JOIN LH_ECOM_SILVER.dbo.silver_sales_order_line AS sol
# MAGIC     ON r.ORDER_LINE_ID = sol.ORDER_LINE_ID
# MAGIC LEFT JOIN LH_ECOM_SILVER.dbo.silver_sales_order AS so
# MAGIC     ON r.SALES_ORDER_ID = so.SALES_ORDER_ID
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_customer AS dc
# MAGIC     ON r.SHOPPER_ID = dc.SHOPPER_ID
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_product AS dp
# MAGIC     ON sol.PRODUCT_ID = dp.PRODUCT_ID
# MAGIC LEFT JOIN LH_ECOM_GOLD.dbo.dim_date AS dd
# MAGIC     ON CAST(r.REQUEST_DATE AS DATE) = dd.DATE_VALUE;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_fact_tables = {
    "fact_sales": "LH_ECOM_GOLD.dbo.fact_sales",
    "fact_payment": "LH_ECOM_GOLD.dbo.fact_payment",
    "fact_refund": "LH_ECOM_GOLD.dbo.fact_refund",
    "fact_inventory": "LH_ECOM_GOLD.dbo.fact_inventory",
    "fact_delivery": "LH_ECOM_GOLD.dbo.fact_delivery",
    "fact_returns": "LH_ECOM_GOLD.dbo.fact_returns"
}

for table_name, full_table_name in gold_fact_tables.items():

    df = spark.table(full_table_name).toPandas()

    print("=" * 60)
    print(f"TABLE: {table_name}")
    print(f"Rows: {df.shape[0]}")
    print(f"Columns: {df.shape[1]}")
    print("\nData types:")
    print(df.dtypes)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
