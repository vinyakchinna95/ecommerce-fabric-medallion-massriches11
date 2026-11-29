# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "52a9bdac-b895-4699-8ca2-3e8f2c5b16c0",
# META       "default_lakehouse_name": "LH_ECOM_BRONZE",
# META       "default_lakehouse_workspace_id": "3d54f54d-a16f-448e-b0b6-ece20f776ebe",
# META       "known_lakehouses": [
# META         {
# META           "id": "52a9bdac-b895-4699-8ca2-3e8f2c5b16c0"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "fe243d7b-0239-45c4-ab1b-60970b1dbb75",
# META       "known_warehouses": [
# META         {
# META           "id": "fe243d7b-0239-45c4-ab1b-60970b1dbb75",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

tables = [
    "SHOPPER_PROFILE",
    "SHOPPER_LOCATION",
    "PRODUCT_CATALOG",
    "PRODUCT_CATEGORY",
    "BRAND_MASTER",
    "SELLER_ACCOUNT",
    "SALES_ORDER",
    "SALES_ORDER_LINE",
    "PAYMENT_TRANSACTION",
    "REFUND_TRANSACTION",
    "DELIVERY_PACKAGE",
    "DELIVERY_EVENT",
    "SHOPPING_CART",
    "CART_ITEM",
    "PRODUCT_REVIEW",
    "PROMOTION_CAMPAIGN",
    "COUPON_USAGE",
    "RETURN_REQUEST",
    "STOCK_BALANCE",
    "STOCK_MOVEMENT"
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql.functions import current_timestamp, input_file_name
from pyspark.sql.utils import AnalysisException

results = []

created_tables = []
replaced_tables = []
skipped_tables = []
failed_tables = []

for table in tables:

    source_path = f"Files/ecommerce/{table}/in/"
    target_table = f"brz_{table.lower()}"

    try:
        # Check whether the source folder exists and contains Parquet files
        try:
            files = mssparkutils.fs.ls(source_path)

            parquet_files = [
                f for f in files
                if f.name.lower().endswith(".parquet")
            ]

        except Exception:
            parquet_files = []

        # If no Parquet files are found, leave the existing Delta table untouched
        if not parquet_files:

            skipped_tables.append(table)

            results.append(
                (table, target_table, "SKIPPED - NO PARQUET FILE")
            )

            print(f"SKIPPED: {table} - No Parquet files found")
            continue

        # Read Parquet files
        df = spark.read.format("parquet").load(source_path)

        # Add ingestion metadata
        df_bronze = (
            df
            .withColumn("INGESTION_TIMESTAMP", current_timestamp())
            .withColumn("SOURCE_FILE_NAME", input_file_name())
        )

        # Check whether the Delta table already exists
        table_exists = spark.catalog.tableExists(target_table)

        # Write new data or replace existing Delta table contents
        (
            df_bronze.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target_table)
        )

        row_count = df_bronze.count()

        if table_exists:

            replaced_tables.append(table)

            results.append(
                (table, target_table, "REPLACED", row_count)
            )

            print(f"REPLACED: {target_table} - Existing Delta table updated")

        else:

            created_tables.append(table)

            results.append(
                (table, target_table, "CREATED", row_count)
            )

            print(f"CREATED: {target_table} - New Delta table created")

    except Exception as e:

        failed_tables.append(table)

        results.append(
            (table, target_table, "FAILED", str(e))
        )

        print(f"FAILED: {table} - {str(e)}")


# Final execution summary
print("\n" + "=" * 65)
print("             BRONZE LAYER EXECUTION SUMMARY")
print("=" * 65)

print(f"\nNew Delta tables created: {len(created_tables)}")
for table in created_tables:
    print(f"  - brz_{table.lower()}")

print(f"\nExisting Delta tables replaced: {len(replaced_tables)}")
for table in replaced_tables:
    print(f"  - brz_{table.lower()}")

print(f"\nTables skipped - No Parquet files found: {len(skipped_tables)}")
for table in skipped_tables:
    print(f"  - {table} (Existing Delta table left unchanged)")

print(f"\nFailed tables: {len(failed_tables)}")
for table in failed_tables:
    print(f"  - {table}")

print("\n" + "=" * 65)
print("BRONZE LAYER EXECUTION COMPLETED")
print("=" * 65)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# All Bronze ingestion and saving completed
print("Bronze processing completed successfully.")

# Stop Spark session
spark.stop()

print("Spark session stopped. Compute resources released.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
