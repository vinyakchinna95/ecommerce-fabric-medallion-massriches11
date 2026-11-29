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

import pandas as pd

dim_customer = spark.table(
    "LH_ECOM_GOLD.dbo.dim_customer"
).toPandas()

dim_product = spark.table(
    "LH_ECOM_GOLD.dbo.dim_product"
).toPandas()

dim_category = spark.table(
    "LH_ECOM_GOLD.dbo.dim_category"
).toPandas()

dim_brand = spark.table(
    "LH_ECOM_GOLD.dbo.dim_brand"
).toPandas()

dim_seller = spark.table(
    "LH_ECOM_GOLD.dbo.dim_seller"
).toPandas()

dim_date = spark.table(
    "LH_ECOM_GOLD.dbo.dim_date"
).toPandas()

dim_promotion = spark.table(
    "LH_ECOM_GOLD.dbo.dim_promotion"
).toPandas()

dim_location = spark.table(
    "LH_ECOM_GOLD.dbo.dim_location"
).toPandas()

fact_sales = spark.table(
    "LH_ECOM_GOLD.dbo.fact_sales"
).toPandas()

fact_payment = spark.table(
    "LH_ECOM_GOLD.dbo.fact_payment"
).toPandas()

fact_refund = spark.table(
    "LH_ECOM_GOLD.dbo.fact_refund"
).toPandas()

fact_inventory = spark.table(
    "LH_ECOM_GOLD.dbo.fact_inventory"
).toPandas()

fact_delivery = spark.table(
    "LH_ECOM_GOLD.dbo.fact_delivery"
).toPandas()

fact_returns = spark.table(
    "LH_ECOM_GOLD.dbo.fact_returns"
).toPandas()

delivery_event_summary = spark.table(
    "LH_ECOM_GOLD.dbo.delivery_event_summary"
).toPandas()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_tables = {
    "dim_customer": dim_customer,
    "dim_product": dim_product,
    "dim_category": dim_category,
    "dim_brand": dim_brand,
    "dim_seller": dim_seller,
    "dim_date": dim_date,
    "dim_promotion": dim_promotion,
    "dim_location": dim_location,
    "fact_sales": fact_sales,
    "fact_payment": fact_payment,
    "fact_refund": fact_refund,
    "fact_inventory": fact_inventory,
    "fact_delivery": fact_delivery,
    "fact_returns": fact_returns,
    "delivery_event_summary": delivery_event_summary
}

for table_name, df in gold_tables.items():
    print("=" * 60)
    print(f"TABLE: {table_name}")
    print(f"Rows: {df.shape[0]}")
    print(f"Columns: {df.shape[1]}")
    print("\nData types:")
    print(df.dtypes)
    print("\nnull values:")
    print(df.isnull().sum())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import pandas as pd

key_checks = {
    "dim_customer": (
        dim_customer,
        [["CUSTOMER_KEY"], ["SHOPPER_ID"]]
    ),
    "dim_product": (
        dim_product,
        [["PRODUCT_KEY"], ["PRODUCT_ID"]]
    ),
    "dim_category": (
        dim_category,
        [["CATEGORY_KEY"], ["CATEGORY_ID"]]
    ),
    "dim_brand": (
        dim_brand,
        [["BRAND_KEY"], ["BRAND_ID"]]
    ),
    "dim_seller": (
        dim_seller,
        [["SELLER_KEY"], ["SELLER_ID"]]
    ),
    "dim_date": (
        dim_date,
        [["DATE_KEY"], ["DATE_VALUE"]]
    ),
    "dim_promotion": (
        dim_promotion,
        [["PROMOTION_KEY"], ["CAMPAIGN_ID"]]
    ),
    "dim_location": (
        dim_location,
        [["LOCATION_KEY"], ["LOCATION_ID"]]
    ),
    "fact_sales": (
        fact_sales,
        [["ORDER_LINE_ID"]]
    ),
    "fact_payment": (
        fact_payment,
        [["PAYMENT_ID"]]
    ),
    "fact_refund": (
        fact_refund,
        [["REFUND_ID"]]
    ),
    "fact_inventory": (
        fact_inventory,
        [["STOCK_ID", "SNAPSHOT_DATE_KEY"]]
    ),
    "fact_delivery": (
        fact_delivery,
        [["PACKAGE_ID"]]
    ),
    "fact_returns": (
        fact_returns,
        [["RETURN_ID"]]
    ),
    "delivery_event_summary": (
        delivery_event_summary,
        [["PACKAGE_ID"]]
    )
}

results = []

for table_name, (df, key_groups) in key_checks.items():
    for keys in key_groups:

        missing_key = df[keys].isna().any(axis=1)
        valid_keys = df.loc[~missing_key, keys]

        duplicate_count = valid_keys.duplicated().sum()
        null_count = missing_key.sum()

        results.append({
            "TABLE": table_name,
            "KEY": " + ".join(keys),
            "ROWS": len(df),
            "NULL_KEY_ROWS": int(null_count),
            "EXTRA_DUPLICATE_ROWS": int(duplicate_count),
            "STATUS": (
                "PASS"
                if null_count == 0 and duplicate_count == 0
                else "REVIEW"
            )
        })

key_quality_report = pd.DataFrame(results)

key_quality_report

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import pandas as pd

relationships = [
    # Dimension relationships
    ("dim_product", dim_product, "CATEGORY_ID",
     "dim_category", dim_category, "CATEGORY_ID"),

    ("dim_product", dim_product, "BRAND_ID",
     "dim_brand", dim_brand, "BRAND_ID"),

    ("dim_category", dim_category, "PARENT_CATEGORY_ID",
     "dim_category", dim_category, "CATEGORY_ID"),

    ("dim_location", dim_location, "SHOPPER_ID",
     "dim_customer", dim_customer, "SHOPPER_ID"),

    # Sales relationships
    ("fact_sales", fact_sales, "CUSTOMER_KEY",
     "dim_customer", dim_customer, "CUSTOMER_KEY"),

    ("fact_sales", fact_sales, "PRODUCT_KEY",
     "dim_product", dim_product, "PRODUCT_KEY"),

    ("fact_sales", fact_sales, "SELLER_KEY",
     "dim_seller", dim_seller, "SELLER_KEY"),

    ("fact_sales", fact_sales, "ORDER_DATE_KEY",
     "dim_date", dim_date, "DATE_KEY"),

    # Payment relationships
    ("fact_payment", fact_payment, "CUSTOMER_KEY",
     "dim_customer", dim_customer, "CUSTOMER_KEY"),

    ("fact_payment", fact_payment, "PAYMENT_DATE_KEY",
     "dim_date", dim_date, "DATE_KEY"),

    # Refund relationships
    ("fact_refund", fact_refund, "CUSTOMER_KEY",
     "dim_customer", dim_customer, "CUSTOMER_KEY"),

    ("fact_refund", fact_refund, "REFUND_DATE_KEY",
     "dim_date", dim_date, "DATE_KEY"),

    # Inventory relationships
    ("fact_inventory", fact_inventory, "PRODUCT_KEY",
     "dim_product", dim_product, "PRODUCT_KEY"),

    ("fact_inventory", fact_inventory, "SNAPSHOT_DATE_KEY",
     "dim_date", dim_date, "DATE_KEY"),

    # Delivery relationships
    ("fact_delivery", fact_delivery, "CUSTOMER_KEY",
     "dim_customer", dim_customer, "CUSTOMER_KEY"),

    ("fact_delivery", fact_delivery, "DISPATCH_DATE_KEY",
     "dim_date", dim_date, "DATE_KEY"),

    # Return relationships
    ("fact_returns", fact_returns, "CUSTOMER_KEY",
     "dim_customer", dim_customer, "CUSTOMER_KEY"),

    ("fact_returns", fact_returns, "PRODUCT_KEY",
     "dim_product", dim_product, "PRODUCT_KEY"),

    ("fact_returns", fact_returns, "REQUEST_DATE_KEY",
     "dim_date", dim_date, "DATE_KEY")
]

results = []
relationship_issue_rows = {}

for (
    table_name, df, key,
    reference_name, reference_df, reference_key
) in relationships:

    null_mask = df[key].isna()

    unmatched_mask = (
        df[key].notna()
        & ~df[key].isin(reference_df[reference_key].dropna())
    )

    null_count = int(null_mask.sum())
    unmatched_count = int(unmatched_mask.sum())

    results.append({
        "TABLE": table_name,
        "COLUMN": key,
        "REFERENCE": f"{reference_name}.{reference_key}",
        "NULL_KEY_ROWS": null_count,
        "UNMATCHED_NON_NULL_ROWS": unmatched_count,
        "STATUS": (
            "REVIEW"
            if null_count > 0 or unmatched_count > 0
            else "PASS"
        )
    })

    if unmatched_count > 0:
        relationship_issue_rows[f"{table_name}.{key}"] = (
            df.loc[unmatched_mask].copy()
        )

relationship_report = pd.DataFrame(results)

relationship_report

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import pandas as pd

fact_rules = {
    "fact_sales": (
        fact_sales,
        {
            "CUSTOMER_KEY": dim_customer["CUSTOMER_KEY"],
            "PRODUCT_KEY": dim_product["PRODUCT_KEY"],
            "SELLER_KEY": dim_seller["SELLER_KEY"],
            "ORDER_DATE_KEY": dim_date["DATE_KEY"]
        }
    ),
    "fact_payment": (
        fact_payment,
        {
            "CUSTOMER_KEY": dim_customer["CUSTOMER_KEY"],
            "PAYMENT_DATE_KEY": dim_date["DATE_KEY"]
        }
    ),
    "fact_refund": (
        fact_refund,
        {
            "CUSTOMER_KEY": dim_customer["CUSTOMER_KEY"],
            "REFUND_DATE_KEY": dim_date["DATE_KEY"]
        }
    ),
    "fact_inventory": (
        fact_inventory,
        {
            "PRODUCT_KEY": dim_product["PRODUCT_KEY"],
            "SNAPSHOT_DATE_KEY": dim_date["DATE_KEY"]
        }
    ),
    "fact_delivery": (
        fact_delivery,
        {
            "CUSTOMER_KEY": dim_customer["CUSTOMER_KEY"],
            "DISPATCH_DATE_KEY": dim_date["DATE_KEY"]
        }
    ),
    "fact_returns": (
        fact_returns,
        {
            "CUSTOMER_KEY": dim_customer["CUSTOMER_KEY"],
            "PRODUCT_KEY": dim_product["PRODUCT_KEY"],
            "REQUEST_DATE_KEY": dim_date["DATE_KEY"]
        }
    )
}

cleaned_fact_tables = {}
removed_fact_rows = {}
summary = []

for name, (df, rules) in fact_rules.items():

    invalid = pd.Series(False, index=df.index)

    for column, valid_keys in rules.items():
        invalid |= (
            df[column].isna()
            | ~df[column].isin(valid_keys.dropna())
        )

    removed_fact_rows[name] = df.loc[invalid].copy()
    cleaned_fact_tables[name] = df.loc[~invalid].copy()

    summary.append({
        "TABLE": name,
        "BEFORE": len(df),
        "REMOVED": int(invalid.sum()),
        "REMAINING": len(cleaned_fact_tables[name])
    })

fact_sales = cleaned_fact_tables["fact_sales"]
fact_payment = cleaned_fact_tables["fact_payment"]
fact_refund = cleaned_fact_tables["fact_refund"]
fact_inventory = cleaned_fact_tables["fact_inventory"]
fact_delivery = cleaned_fact_tables["fact_delivery"]
fact_returns = cleaned_fact_tables["fact_returns"]

print("REMOVAL SUMMARY")
print(pd.DataFrame(summary).to_string(index=False))

# Verify the filtered DataFrames without reading from Spark again
for name, (_, rules) in fact_rules.items():

    df = cleaned_fact_tables[name]

    print("\n" + "=" * 60)
    print(f"TABLE: {name}")
    print(f"Remaining rows: {len(df)}")
    print("\nNull surrogate keys:")
    print(df[list(rules)].isna().sum().to_string())

print("\nSaved Gold Delta tables have NOT been changed.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

checks_to_inspect = {
    "dim_product.CATEGORY_ID": "CATEGORY_ID",
    "dim_product.BRAND_ID": "BRAND_ID",
    "dim_category.PARENT_CATEGORY_ID": "PARENT_CATEGORY_ID"
}

for check_name, column in checks_to_inspect.items():

    print("=" * 60)
    print(f"RELATIONSHIP: {check_name}")

    issue_df = relationship_issue_rows.get(check_name)

    if issue_df is not None and not issue_df.empty:
        print(f"Affected rows: {len(issue_df)}")

        print("\nUnmatched IDs and affected row counts:")
        display(
            issue_df[column]
            .value_counts()
            .rename_axis(column)
            .reset_index(name="AFFECTED_ROWS")
        )

        print("\nAffected records:")
        display(issue_df)
    else:
        print("No unmatched IDs found.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_product_check = spark.table(
    "LH_ECOM_SILVER.dbo.silver_product_catalog"
).toPandas()

silver_category_check = spark.table(
    "LH_ECOM_SILVER.dbo.silver_product_category"
).toPandas()

silver_brand_check = spark.table(
    "LH_ECOM_SILVER.dbo.silver_brand_master"
).toPandas()


print("=" * 60)
print("SILVER PRODUCTS WITH CATEGORY_ID = 999999")

rows = silver_product_check.loc[
    silver_product_check["CATEGORY_ID"].eq(999999),
    ["PRODUCT_ID", "CATEGORY_ID", "BRAND_ID"]
]

print(f"Rows: {len(rows)}")
print(rows.to_string(index=False))


print("=" * 60)
print("SILVER PRODUCTS WITH BRAND_ID = 999999 OR 30533")

rows = silver_product_check.loc[
    silver_product_check["BRAND_ID"].isin([999999, 30533]),
    ["PRODUCT_ID", "CATEGORY_ID", "BRAND_ID"]
]

print(f"Rows: {len(rows)}")
print(rows.to_string(index=False))


print("=" * 60)
print("SILVER CATEGORIES WITH PARENT_CATEGORY_ID = 999999")

rows = silver_category_check.loc[
    silver_category_check["PARENT_CATEGORY_ID"].eq(999999),
    ["CATEGORY_ID", "CATEGORY_NAME", "PARENT_CATEGORY_ID"]
]

print(f"Rows: {len(rows)}")
print(rows.to_string(index=False))


print("=" * 60)
print("DO THE REFERENCED CATEGORY AND BRANDS EXIST IN SILVER?")

category_rows = silver_category_check.loc[
    silver_category_check["CATEGORY_ID"].eq(999999),
    ["CATEGORY_ID", "CATEGORY_NAME"]
]

brand_rows = silver_brand_check.loc[
    silver_brand_check["BRAND_ID"].isin([999999, 30533]),
    ["BRAND_ID", "BRAND_NAME"]
]

print("\nCategory 999999:")
print(category_rows.to_string(index=False))

print("\nBrands 999999 and 30533:")
print(brand_rows.to_string(index=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import pandas as pd

# Rebuild this dictionary to use the current filtered DataFrames
gold_tables = {
    "dim_customer": dim_customer,
    "dim_product": dim_product,
    "dim_category": dim_category,
    "dim_brand": dim_brand,
    "dim_seller": dim_seller,
    "dim_date": dim_date,
    "dim_promotion": dim_promotion,
    "dim_location": dim_location,
    "fact_sales": fact_sales,
    "fact_payment": fact_payment,
    "fact_refund": fact_refund,
    "fact_inventory": fact_inventory,
    "fact_delivery": fact_delivery,
    "fact_returns": fact_returns,
    "delivery_event_summary": delivery_event_summary
}

def show_report(title, rows):
    print("\n" + "=" * 90)
    print(title)
    print("=" * 90)

    report = pd.DataFrame(rows)

    if report.empty:
        print("No records to report.")
    else:
        print(report.to_string(index=False))

    return report


# 1. COLUMN PROFILE
profile_rows = []
table_rows = []

for name, df in gold_tables.items():

    table_rows.append({
        "TABLE": name,
        "ROWS": len(df),
        "COLUMNS": len(df.columns),
        "EXTRA_FULL_ROW_DUPLICATES": int(df.duplicated().sum())
    })

    for column in df.columns:
        series = df[column]

        blank_count = series.map(
            lambda value: isinstance(value, str) and value.strip() == ""
        ).sum()

        profile_rows.append({
            "TABLE": name,
            "COLUMN": column,
            "DTYPE": str(series.dtype),
            "NULLS": int(series.isna().sum()),
            "BLANK_STRINGS": int(blank_count)
        })

table_report = show_report("1A. TABLE SUMMARY", table_rows)
column_report = show_report("1B. COLUMN TYPES AND COMPLETENESS", profile_rows)


# 2. KEY AND GRAIN CHECKS
key_definitions = {
    "dim_customer": [["CUSTOMER_KEY"], ["SHOPPER_ID"]],
    "dim_product": [["PRODUCT_KEY"], ["PRODUCT_ID"]],
    "dim_category": [["CATEGORY_KEY"], ["CATEGORY_ID"]],
    "dim_brand": [["BRAND_KEY"], ["BRAND_ID"]],
    "dim_seller": [["SELLER_KEY"], ["SELLER_ID"]],
    "dim_date": [["DATE_KEY"], ["DATE_VALUE"]],
    "dim_promotion": [["PROMOTION_KEY"], ["CAMPAIGN_ID"]],
    "dim_location": [["LOCATION_KEY"], ["LOCATION_ID"]],
    "fact_sales": [["ORDER_LINE_ID"]],
    "fact_payment": [["PAYMENT_ID"]],
    "fact_refund": [["REFUND_ID"]],
    "fact_inventory": [["STOCK_ID", "SNAPSHOT_DATE_KEY"]],
    "fact_delivery": [["PACKAGE_ID"]],
    "fact_returns": [["RETURN_ID"]],
    "delivery_event_summary": [["PACKAGE_ID"]]
}

key_rows = []

for name, key_groups in key_definitions.items():
    df = gold_tables[name]

    for keys in key_groups:
        missing = df[keys].isna().any(axis=1)
        valid = df.loc[~missing, keys]

        null_count = int(missing.sum())
        duplicates = int(valid.duplicated().sum())

        key_rows.append({
            "TABLE": name,
            "KEY": " + ".join(keys),
            "NULL_KEY_ROWS": null_count,
            "EXTRA_DUPLICATE_ROWS": duplicates,
            "STATUS": (
                "PASS"
                if null_count == 0 and duplicates == 0
                else "REVIEW"
            )
        })

key_report = show_report("2. KEYS AND FACT GRAIN", key_rows)


# 3. RELATIONSHIPS
relationship_definitions = [
    ("dim_product", "CATEGORY_ID", "dim_category", "CATEGORY_ID"),
    ("dim_product", "BRAND_ID", "dim_brand", "BRAND_ID"),
    ("dim_category", "PARENT_CATEGORY_ID", "dim_category", "CATEGORY_ID"),
    ("dim_location", "SHOPPER_ID", "dim_customer", "SHOPPER_ID"),

    ("fact_sales", "CUSTOMER_KEY", "dim_customer", "CUSTOMER_KEY"),
    ("fact_sales", "PRODUCT_KEY", "dim_product", "PRODUCT_KEY"),
    ("fact_sales", "SELLER_KEY", "dim_seller", "SELLER_KEY"),
    ("fact_sales", "ORDER_DATE_KEY", "dim_date", "DATE_KEY"),

    ("fact_payment", "CUSTOMER_KEY", "dim_customer", "CUSTOMER_KEY"),
    ("fact_payment", "PAYMENT_DATE_KEY", "dim_date", "DATE_KEY"),

    ("fact_refund", "CUSTOMER_KEY", "dim_customer", "CUSTOMER_KEY"),
    ("fact_refund", "REFUND_DATE_KEY", "dim_date", "DATE_KEY"),

    ("fact_inventory", "PRODUCT_KEY", "dim_product", "PRODUCT_KEY"),
    ("fact_inventory", "SNAPSHOT_DATE_KEY", "dim_date", "DATE_KEY"),

    ("fact_delivery", "CUSTOMER_KEY", "dim_customer", "CUSTOMER_KEY"),
    ("fact_delivery", "DISPATCH_DATE_KEY", "dim_date", "DATE_KEY"),

    ("fact_returns", "CUSTOMER_KEY", "dim_customer", "CUSTOMER_KEY"),
    ("fact_returns", "PRODUCT_KEY", "dim_product", "PRODUCT_KEY"),
    ("fact_returns", "REQUEST_DATE_KEY", "dim_date", "DATE_KEY")
]

relationship_rows = []
relationship_issue_rows = {}

for name, column, reference_name, reference_column in relationship_definitions:

    df = gold_tables[name]
    reference_df = gold_tables[reference_name]

    null_mask = df[column].isna()

    unmatched_mask = (
        df[column].notna()
        & ~df[column].isin(reference_df[reference_column].dropna())
    )

    null_count = int(null_mask.sum())
    unmatched_count = int(unmatched_mask.sum())

    relationship_rows.append({
        "TABLE": name,
        "COLUMN": column,
        "REFERENCE": f"{reference_name}.{reference_column}",
        "NULL_KEY_ROWS": null_count,
        "UNMATCHED_NON_NULL_ROWS": unmatched_count,
        "STATUS": (
            "PASS"
            if null_count == 0 and unmatched_count == 0
            else "REVIEW"
        )
    })

    if unmatched_count:
        relationship_issue_rows[f"{name}.{column}"] = (
            df.loc[unmatched_mask].copy()
        )

relationship_report = show_report(
    "3. DIMENSION RELATIONSHIPS",
    relationship_rows
)


# 4. NUMERIC MEASURES
numeric_columns = {
    "dim_product": ["SELLING_PRICE", "COST_PRICE"],
    "dim_seller": ["SELLER_RATING"],
    "dim_promotion": [
        "DISCOUNT_VALUE", "MINIMUM_ORDER_VALUE", "MAXIMUM_DISCOUNT"
    ],
    "fact_sales": [
        "QUANTITY", "UNIT_PRICE", "DISCOUNT_VALUE",
        "TAX_VALUE", "LINE_VALUE"
    ],
    "fact_payment": ["PAYMENT_AMOUNT"],
    "fact_refund": ["REFUND_AMOUNT"],
    "fact_inventory": [
        "AVAILABLE_UNITS", "RESERVED_UNITS",
        "DAMAGED_UNITS", "REORDER_LEVEL"
    ],
    "fact_delivery": [
        "DELIVERY_DAYS", "DELIVERY_DELAY_DAYS", "EVENT_COUNT"
    ],
    "fact_returns": ["REFUND_AMOUNT", "RETURN_COUNT"],
    "delivery_event_summary": ["EVENT_COUNT"]
}

numeric_rows = []

for name, columns in numeric_columns.items():
    for column in columns:
        original = gold_tables[name][column]

        # Temporary conversion for inspection only
        numeric = pd.to_numeric(original, errors="coerce")

        numeric_rows.append({
            "TABLE": name,
            "COLUMN": column,
            "NULLS": int(original.isna().sum()),
            "NON_NUMERIC": int(
                (original.notna() & numeric.isna()).sum()
            ),
            "NEGATIVE": int(numeric.lt(0).sum()),
            "ZERO": int(numeric.eq(0).sum()),
            "MIN": numeric.min(),
            "MAX": numeric.max()
        })

numeric_report = show_report("4. NUMERIC VALUE PROFILE", numeric_rows)


# 5. DATE PARSING
date_columns = {
    "dim_customer": [
        "DATE_OF_BIRTH", "REGISTRATION_DATE",
        "LAST_LOGIN_DATE", "MODIFIED_AT"
    ],
    "dim_product": ["CREATED_AT", "MODIFIED_AT"],
    "dim_category": ["CREATED_AT"],
    "dim_brand": ["CREATED_AT"],
    "dim_seller": ["JOIN_DATE"],
    "dim_date": ["DATE_VALUE"],
    "dim_promotion": ["START_DATE", "END_DATE"],
    "dim_location": ["CREATED_AT"]
}

date_rows = []

for name, columns in date_columns.items():
    for column in columns:
        original = gold_tables[name][column]
        parsed = pd.to_datetime(original, errors="coerce")

        date_rows.append({
            "TABLE": name,
            "COLUMN": column,
            "NULLS": int(original.isna().sum()),
            "UNPARSEABLE_NON_NULL": int(
                (original.notna() & parsed.isna()).sum()
            ),
            "MIN_DATE": parsed.min(),
            "MAX_DATE": parsed.max()
        })

date_report = show_report("5. DATE PARSING AND RANGES", date_rows)


# 6. BASIC DATE AND VALUE RULES
rule_rows = []

product_created = pd.to_datetime(
    dim_product["CREATED_AT"], errors="coerce"
)
product_modified = pd.to_datetime(
    dim_product["MODIFIED_AT"], errors="coerce"
)

rule_rows.append({
    "TABLE": "dim_product",
    "RULE": "MODIFIED_AT earlier than CREATED_AT",
    "ROWS_TO_REVIEW": int(
        (product_modified < product_created).sum()
    )
})

promotion_start = pd.to_datetime(
    dim_promotion["START_DATE"], errors="coerce"
)
promotion_end = pd.to_datetime(
    dim_promotion["END_DATE"], errors="coerce"
)

rule_rows.append({
    "TABLE": "dim_promotion",
    "RULE": "END_DATE earlier than START_DATE",
    "ROWS_TO_REVIEW": int(
        (promotion_end < promotion_start).sum()
    )
})

return_count = pd.to_numeric(
    fact_returns["RETURN_COUNT"], errors="coerce"
)

rule_rows.append({
    "TABLE": "fact_returns",
    "RULE": "RETURN_COUNT missing, non-numeric, or not equal to 1",
    "ROWS_TO_REVIEW": int(
        (return_count.isna() | return_count.ne(1)).sum()
    )
})

dates = pd.to_datetime(
    dim_date["DATE_VALUE"], errors="coerce"
).dropna().dt.normalize()

if not dates.empty:
    expected_dates = pd.date_range(
        dates.min(), dates.max(), freq="D"
    )
    missing_dates = expected_dates.difference(
        pd.DatetimeIndex(dates.unique())
    )

    rule_rows.append({
        "TABLE": "dim_date",
        "RULE": "Missing calendar dates between minimum and maximum",
        "ROWS_TO_REVIEW": len(missing_dates)
    })

    rule_rows.append({
        "TABLE": "dim_date",
        "RULE": "DATE_VALUE contains a non-midnight time",
        "ROWS_TO_REVIEW": int(
            (
                pd.to_datetime(dim_date["DATE_VALUE"], errors="coerce")
                != pd.to_datetime(
                    dim_date["DATE_VALUE"], errors="coerce"
                ).dt.normalize()
            )
            .where(dim_date["DATE_VALUE"].notna(), False)
            .sum()
        )
    })

rule_report = show_report("6. BASIC DATE AND VALUE RULES", rule_rows)

print("\nChecks complete. No DataFrames or Delta tables were modified.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import pandas as pd

key_checks = {
    "dim_customer": (
        dim_customer,
        [["CUSTOMER_KEY"], ["SHOPPER_ID"]]
    ),
    "dim_product": (
        dim_product,
        [["PRODUCT_KEY"], ["PRODUCT_ID"]]
    ),
    "dim_category": (
        dim_category,
        [["CATEGORY_KEY"], ["CATEGORY_ID"]]
    ),
    "dim_brand": (
        dim_brand,
        [["BRAND_KEY"], ["BRAND_ID"]]
    ),
    "dim_seller": (
        dim_seller,
        [["SELLER_KEY"], ["SELLER_ID"]]
    ),
    "dim_date": (
        dim_date,
        [["DATE_KEY"], ["DATE_VALUE"]]
    ),
    "dim_promotion": (
        dim_promotion,
        [["PROMOTION_KEY"], ["CAMPAIGN_ID"]]
    ),
    "dim_location": (
        dim_location,
        [["LOCATION_KEY"], ["LOCATION_ID"]]
    ),
    "fact_sales": (
        fact_sales,
        [["ORDER_LINE_ID"]]
    ),
    "fact_payment": (
        fact_payment,
        [["PAYMENT_ID"]]
    ),
    "fact_refund": (
        fact_refund,
        [["REFUND_ID"]]
    ),
    "fact_inventory": (
        fact_inventory,
        [["STOCK_ID", "SNAPSHOT_DATE_KEY"]]
    ),
    "fact_delivery": (
        fact_delivery,
        [["PACKAGE_ID"]]
    ),
    "fact_returns": (
        fact_returns,
        [["RETURN_ID"]]
    ),
    "delivery_event_summary": (
        delivery_event_summary,
        [["PACKAGE_ID"]]
    )
}

results = []

for table_name, (df, key_groups) in key_checks.items():
    for keys in key_groups:

        missing_key = df[keys].isna().any(axis=1)
        valid_keys = df.loc[~missing_key, keys]

        duplicate_count = valid_keys.duplicated().sum()
        null_count = missing_key.sum()

        results.append({
            "TABLE": table_name,
            "KEY": " + ".join(keys),
            "ROWS": len(df),
            "NULL_KEY_ROWS": int(null_count),
            "EXTRA_DUPLICATE_ROWS": int(duplicate_count),
            "STATUS": (
                "PASS"
                if null_count == 0 and duplicate_count == 0
                else "REVIEW"
            )
        })

key_quality_report = pd.DataFrame(results)

key_quality_report

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
