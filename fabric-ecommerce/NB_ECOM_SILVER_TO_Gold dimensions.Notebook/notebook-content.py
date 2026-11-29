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
# META           "id": "6fb43e89-38c6-4817-b6ef-1ae2936c86f3"
# META         },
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

import pandas as pd

# Dimension source tables
silver_shopper_profile = spark.table(
    "LH_ECOM_SILVER.dbo.silver_shopper_profile"
).toPandas()

silver_product_catalog = spark.table(
    "LH_ECOM_SILVER.dbo.silver_product_catalog"
).toPandas()

silver_product_category = spark.table(
    "LH_ECOM_SILVER.dbo.silver_product_category"
).toPandas()

silver_brand_master = spark.table(
    "LH_ECOM_SILVER.dbo.silver_brand_master"
).toPandas()

silver_seller_account = spark.table(
    "LH_ECOM_SILVER.dbo.silver_seller_account"
).toPandas()

silver_promotion_campaign = spark.table(
    "LH_ECOM_SILVER.dbo.silver_promotion_campaign"
).toPandas()

silver_shopper_location = spark.table(
    "LH_ECOM_SILVER.dbo.silver_shopper_location"
).toPandas()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_shopper_profile = spark.table(
    "LH_ECOM_SILVER.dbo.silver_shopper_profile"
).toPandas()

print(silver_shopper_profile.shape)
silver_shopper_profile.head()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dimension_sources = {
    "silver_shopper_profile": silver_shopper_profile,
    "silver_product_catalog": silver_product_catalog,
    "silver_product_category": silver_product_category,
    "silver_brand_master": silver_brand_master,
    "silver_seller_account": silver_seller_account,
    "silver_promotion_campaign": silver_promotion_campaign,
    "silver_shopper_location": silver_shopper_location
}

for name, df in dimension_sources.items():

    print("=" * 60)
    print(f"TABLE: {name}")
    print(f"Rows: {df.shape[0]}")
    print(f"Columns: {df.shape[1]}")
    print("Columns:")
    print(df.columns.tolist())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

business_keys = {
    "silver_shopper_profile": ("SHOPPER_ID", silver_shopper_profile),
    "silver_product_catalog": ("PRODUCT_ID", silver_product_catalog),
    "silver_product_category": ("CATEGORY_ID", silver_product_category),
    "silver_brand_master": ("BRAND_ID", silver_brand_master),
    "silver_seller_account": ("SELLER_ID", silver_seller_account),
    "silver_promotion_campaign": ("CAMPAIGN_ID", silver_promotion_campaign),
    "silver_shopper_location": ("LOCATION_ID", silver_shopper_location)
}

for table_name, (key_column, df) in business_keys.items():

    print("=" * 60)
    print(f"TABLE: {table_name}")
    print(f"BUSINESS KEY: {key_column}")

    null_count = df[key_column].isna().sum()
    duplicate_count = df[key_column].duplicated().sum()

    print(f"Null business keys: {null_count}")
    print(f"Duplicate business keys: {duplicate_count}")

    if null_count > 0:
        print("Rows with null business key:")
        display(df[df[key_column].isna()])

    if duplicate_count > 0:
        print("Duplicate business key values:")
        display(df[df[key_column].duplicated(keep=False)])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_stock_balance = spark.table(
    "LH_ECOM_SILVER.dbo.silver_stock_balance"
).toPandas()

print(silver_stock_balance.shape)
print(silver_stock_balance.columns.tolist())

silver_stock_balance.head()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import pandas as pd
import numpy as np

date_range = pd.date_range(
    start="2022-10-10",
    end="2027-01-23",
    freq="D"
)

dim_date = pd.DataFrame({
    "DATE_VALUE": date_range
})

dim_date["DATE_KEY"] = range(1, len(dim_date) + 1)

dim_date["YEAR"] = dim_date["DATE_VALUE"].dt.year
dim_date["QUARTER"] = dim_date["DATE_VALUE"].dt.quarter
dim_date["MONTH_NUMBER"] = dim_date["DATE_VALUE"].dt.month
dim_date["MONTH_NAME"] = dim_date["DATE_VALUE"].dt.strftime("%B")
dim_date["DAY_OF_MONTH"] = dim_date["DATE_VALUE"].dt.day
dim_date["DAY_OF_WEEK_NUMBER"] = dim_date["DATE_VALUE"].dt.dayofweek + 1
dim_date["DAY_NAME"] = dim_date["DATE_VALUE"].dt.strftime("%A")
dim_date["WEEK_OF_YEAR"] = dim_date["DATE_VALUE"].dt.isocalendar().week.astype(int)
dim_date["IS_WEEKEND"] = np.where(
    dim_date["DATE_VALUE"].dt.dayofweek >= 5,
    "Y",
    "N"
)

dim_date = dim_date[[
    "DATE_KEY",
    "DATE_VALUE",
    "YEAR",
    "QUARTER",
    "MONTH_NUMBER",
    "MONTH_NAME",
    "DAY_OF_MONTH",
    "DAY_OF_WEEK_NUMBER",
    "DAY_NAME",
    "WEEK_OF_YEAR",
    "IS_WEEKEND"
]]

print(dim_date.shape)
dim_date.head()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark_df_dim_date = spark.createDataFrame(dim_date)

spark_df_dim_date.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("LH_ECOM_GOLD.dbo.dim_date")

print("Created Gold table: LH_ECOM_GOLD.dbo.dim_date")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dimension_tables = {
    "dim_customer": (
        silver_shopper_profile,
        "CUSTOMER_KEY",
        "SHOPPER_ID"
    ),
    "dim_product": (
        silver_product_catalog,
        "PRODUCT_KEY",
        "PRODUCT_ID"
    ),
    "dim_category": (
        silver_product_category,
        "CATEGORY_KEY",
        "CATEGORY_ID"
    ),
    "dim_brand": (
        silver_brand_master,
        "BRAND_KEY",
        "BRAND_ID"
    ),
    "dim_seller": (
        silver_seller_account,
        "SELLER_KEY",
        "SELLER_ID"
    ),
    "dim_promotion": (
        silver_promotion_campaign,
        "PROMOTION_KEY",
        "CAMPAIGN_ID"
    ),
    "dim_location": (
        silver_shopper_location,
        "LOCATION_KEY",
        "LOCATION_ID"
    )
}

for gold_table_name, (df, surrogate_key, business_key) in dimension_tables.items():

    df = df.copy()

    # Generate surrogate key
    df[surrogate_key] = range(1, len(df) + 1)

    # Put surrogate key and business key first
    columns = [surrogate_key, business_key] + [
        col for col in df.columns
        if col not in [surrogate_key, business_key]
    ]

    df = df[columns]

    # Save Gold Delta table
    spark_df = spark.createDataFrame(df)

    full_table_name = f"LH_ECOM_GOLD.dbo.{gold_table_name}"

    spark_df.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(full_table_name)

    print(f"Created Gold table: {full_table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_dimensions = [
    "dim_customer",
    "dim_product",
    "dim_category",
    "dim_brand",
    "dim_seller",
    "dim_date",
    "dim_promotion",
    "dim_location"
]

for table_name in gold_dimensions:

    full_table_name = f"LH_ECOM_GOLD.dbo.{table_name}"

    row_count = spark.table(full_table_name).count()

    print(f"{full_table_name}: {row_count} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_dimensions = {
    "dim_customer": ("CUSTOMER_KEY", "SHOPPER_ID"),
    "dim_product": ("PRODUCT_KEY", "PRODUCT_ID"),
    "dim_category": ("CATEGORY_KEY", "CATEGORY_ID"),
    "dim_brand": ("BRAND_KEY", "BRAND_ID"),
    "dim_seller": ("SELLER_KEY", "SELLER_ID"),
    "dim_date": ("DATE_KEY", "DATE_VALUE"),
    "dim_promotion": ("PROMOTION_KEY", "CAMPAIGN_ID"),
    "dim_location": ("LOCATION_KEY", "LOCATION_ID")
}

for table_name, (surrogate_key, business_key) in gold_dimensions.items():

    df = spark.table(f"LH_ECOM_GOLD.dbo.{table_name}").toPandas()

    print("=" * 60)
    print(f"TABLE: {table_name}")

    null_surrogate_keys = df[surrogate_key].isna().sum()
    duplicate_surrogate_keys = df[surrogate_key].duplicated().sum()
    null_business_keys = df[business_key].isna().sum()
    duplicate_business_keys = df[business_key].duplicated().sum()

    print(f"Null surrogate keys: {null_surrogate_keys}")
    print(f"Duplicate surrogate keys: {duplicate_surrogate_keys}")
    print(f"Null business keys: {null_business_keys}")
    print(f"Duplicate business keys: {duplicate_business_keys}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
