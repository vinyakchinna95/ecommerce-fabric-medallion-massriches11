# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "6fb43e89-38c6-4817-b6ef-1ae2936c86f3",
# META       "default_lakehouse_name": "LH_ECOM_SILVER",
# META       "default_lakehouse_workspace_id": "3d54f54d-a16f-448e-b0b6-ece20f776ebe",
# META       "known_lakehouses": [
# META         {
# META           "id": "6fb43e89-38c6-4817-b6ef-1ae2936c86f3"
# META         },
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
import numpy as np

brz_brand_master = spark.table("LH_ECOM_BRONZE.dbo.brz_brand_master").toPandas()

brz_cart_item = spark.table("LH_ECOM_BRONZE.dbo.brz_cart_item").toPandas()

brz_coupon_usage = spark.table("LH_ECOM_BRONZE.dbo.brz_coupon_usage").toPandas()

brz_delivery_event = spark.table("LH_ECOM_BRONZE.dbo.brz_delivery_event").toPandas()

brz_delivery_package = spark.table("LH_ECOM_BRONZE.dbo.brz_delivery_package").toPandas()

brz_payment_transaction = spark.table("LH_ECOM_BRONZE.dbo.brz_payment_transaction").toPandas()

brz_product_catalog = spark.table("LH_ECOM_BRONZE.dbo.brz_product_catalog").toPandas()

brz_product_category = spark.table("LH_ECOM_BRONZE.dbo.brz_product_category").toPandas()

brz_product_review = spark.table("LH_ECOM_BRONZE.dbo.brz_product_review").toPandas()

brz_promotion_campaign = spark.table("LH_ECOM_BRONZE.dbo.brz_promotion_campaign").toPandas()

brz_refund_transaction = spark.table("LH_ECOM_BRONZE.dbo.brz_refund_transaction").toPandas()

brz_return_request = spark.table("LH_ECOM_BRONZE.dbo.brz_return_request").toPandas()

brz_sales_order = spark.table("LH_ECOM_BRONZE.dbo.brz_sales_order").toPandas()

brz_sales_order_line = spark.table("LH_ECOM_BRONZE.dbo.brz_sales_order_line").toPandas()

brz_seller_account = spark.table("LH_ECOM_BRONZE.dbo.brz_seller_account").toPandas()

brz_shopper_location = spark.table("LH_ECOM_BRONZE.dbo.brz_shopper_location").toPandas()

brz_shopper_profile = spark.table("LH_ECOM_BRONZE.dbo.brz_shopper_profile").toPandas()

brz_shopping_cart = spark.table("LH_ECOM_BRONZE.dbo.brz_shopping_cart").toPandas()

brz_stock_balance = spark.table("LH_ECOM_BRONZE.dbo.brz_stock_balance").toPandas()

brz_stock_movement = spark.table("LH_ECOM_BRONZE.dbo.brz_stock_movement").toPandas()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### brz_brand_master

# CELL ********************

brz_brand_master.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master[
    brz_brand_master.duplicated(subset=["BRAND_ID"], keep=False)
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

text_columns = [
    "BRAND_NAME",
    "BRAND_DESCRIPTION",
    "COUNTRY_OF_ORIGIN",
    "WEBSITE_NAME"
]

for column in text_columns:
    brz_brand_master[column] = (
        brz_brand_master[column]
        .str.strip()
        .replace("", pd.NA)
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master.isna().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master.loc[
    brz_brand_master["BRAND_NAME"].isna(),
    [
        "BRAND_ID",
        "BRAND_NAME",
        "BRAND_DESCRIPTION",
        "WEBSITE_NAME",
        "SOURCE_FILE_NAME"
    ]
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master["ACTIVE_FLAG"] = (
    brz_brand_master["ACTIVE_FLAG"].astype("boolean")
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master["ACTIVE_FLAG"].value_counts(dropna=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master["COUNTRY_OF_ORIGIN"].value_counts(dropna=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master["COUNTRY_OF_ORIGIN"] = (
    brz_brand_master["COUNTRY_OF_ORIGIN"].str.upper()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master["COUNTRY_OF_ORIGIN"].value_counts(dropna=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master["WEBSITE_NAME"].drop_duplicates().head(30)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master["WEBSITE_NAME"] = (
    brz_brand_master["WEBSITE_NAME"].str.lower()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master["WEBSITE_NAME"] = (
    brz_brand_master["WEBSITE_NAME"]
    .replace("www.invalid website", pd.NA)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master["WEBSITE_NAME"].value_counts(dropna=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master["BRAND_NAME"].value_counts(dropna=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master["BRAND_NAME"] = (
    brz_brand_master["BRAND_NAME"].str.upper()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master.dtypes

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master.isna().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master[
    ["BRAND_NAME", "BRAND_DESCRIPTION"]
].value_counts(dropna=False).reset_index(name="COUNT")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Extract the name from the description
name_from_description = (
    brz_brand_master["BRAND_DESCRIPTION"]
    .str.upper()
    .str.extract(
        r"^(.+?)(?:\s*-\s*QUALITY PRODUCTS|\s+PRODUCTS)$",
        expand=False
    )
    .str.strip()
)

# Use only names already present in BRAND_NAME
known_brands = brz_brand_master["BRAND_NAME"].dropna().unique()

# Update only missing names with a recognized match
mask = (
    brz_brand_master["BRAND_NAME"].isna()
    & name_from_description.isin(known_brands)
)

brz_brand_master.loc[mask, "BRAND_NAME"] = name_from_description.loc[mask]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master[
    ["BRAND_NAME", "ACTIVE_FLAG"]
].value_counts(dropna=False).reset_index(name="COUNT")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master = brz_brand_master.dropna(
    subset=["BRAND_NAME", "BRAND_DESCRIPTION"],
    how="all"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_brand_master.isna().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### brz_shopper_profile

# CELL ********************

brz_shopper_profile.head().T

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_profile.isna().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_profile.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

text_columns = [
    "FIRST_NAME",
    "LAST_NAME",
    "EMAIL_ADDRESS",
    "MOBILE_NUMBER",
    "GENDER",
    "ACCOUNT_STATUS"
]

for column in text_columns:
    brz_shopper_profile[column] = (
        brz_shopper_profile[column]
        .str.lower()
        .str.strip()
        .replace("", pd.NA)
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_profile.isna().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_profile["ACCOUNT_STATUS"].value_counts(dropna=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_profile["ACCOUNT_STATUS"].value_counts(dropna=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_profile["GENDER"].value_counts(dropna=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_profile["GENDER"] = (
    brz_shopper_profile["GENDER"]
    .replace({
        "m": "male",
        "f": "female"
    })
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_profile["GENDER"].value_counts(dropna=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_profile["EMAIL_ADDRESS"].head(30)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_profile["FIRST_NAME"] = (
    brz_shopper_profile["FIRST_NAME"]
    .astype("string")
    .str.strip()
    .str.title()
)

brz_shopper_profile["LAST_NAME"] = (
    brz_shopper_profile["LAST_NAME"]
    .astype("string")
    .str.strip()
    .str.title()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_profile.head(10)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### brz_SHOPPER_LOCATION

# CELL ********************

brz_shopper_location.head(20)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_location.isna().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_location.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

text_columns = [
    "LOCATION_TYPE",
    "CITY_NAME",
    "STATE_NAME",
    "ZIP_CODE",
    "COUNTRY_NAME",
]

for col in text_columns:
    brz_shopper_location[col] = (
        brz_shopper_location[col]
        .astype("string")
        .str.strip()
        .str.title()
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

city_to_state = {
    "hyderabad": "Telangana",
    "bengaluru": "Karnataka",
    "bangalore": "Karnataka",
    "chennai": "Tamil Nadu",
    "pune": "Maharashtra",
    "jaipur": "Rajasthan",
    "mumbai": "Maharashtra",
    "kolkata": "West Bengal",
    "lucknow": "Uttar Pradesh",
    "coimbatore": "Tamil Nadu",
    "ahmedabad": "Gujarat",
    "delhi": "Delhi",
    "visakhapatnam": "Andhra Pradesh"
}

brz_shopper_location["STATE_NAME"] = (
    brz_shopper_location["STATE_NAME"].fillna(
        brz_shopper_location["CITY_NAME"]
        .astype("string")
        .str.strip()
        .str.lower()
        .map(city_to_state)
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_location["COUNTRY_NAME"].value_counts(dropna=False)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_location["STATE_NAME"].value_counts(dropna=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_location["CITY_NAME"].value_counts(dropna=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

city_to_state = {
    "Hyderabad": "Telangana",
    "Bengaluru": "Karnataka",
    "Bangalore": "Karnataka",
    "Chennai": "Tamil Nadu",
    "Pune": "Maharashtra",
    "Jaipur": "Rajasthan",
    "Mumbai": "Maharashtra",
    "Kolkata": "West Bengal",
    "Lucknow": "Uttar Pradesh",
    "Coimbatore": "Tamil Nadu",
    "Ahmedabad": "Gujarat",
    "Delhi": "Delhi",
    "Visakhapatnam": "Andhra Pradesh"
}

city_clean = (
    brz_shopper_location["CITY_NAME"]
    .astype("string")
    .str.strip()
)

expected_state = city_clean.map(city_to_state)

brz_shopper_location.loc[
    expected_state.notna(),
    "STATE_NAME"
] = expected_state[expected_state.notna()]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_location["STATE_NAME"].value_counts(dropna=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_location.loc[
    brz_shopper_location["CITY_NAME"].isna()
    & (brz_shopper_location["STATE_NAME"] == "Telangana"),
    "CITY_NAME"
] = "Hyderabad"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_location[
    ["CITY_NAME", "STATE_NAME"]
].value_counts(dropna=False).head(30)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_location.loc[
    brz_shopper_location["STATE_NAME"].notna()
    & brz_shopper_location["CITY_NAME"].notna()
    & brz_shopper_location["COUNTRY_NAME"].isna(),
    "COUNTRY_NAME"
] = "India"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopper_location.head(20)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### PRODUCT_CATEGORY


# CELL ********************

brz_product_category.head()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_product_category.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_product_category["CATEGORY_NAME"].value_counts(dropna=False)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_product_category["CATEGORY_DESCRIPTION"].value_counts(dropna=False)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************



brz_product_category["ACTIVE_FLAG"].value_counts(dropna=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_product_category["CATEGORY_DESCRIPTION"] = (
    brz_product_category["CATEGORY_DESCRIPTION"]
    .str.strip()
    .str.replace(r"\s+", " ", regex=True)
    .str.title()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_product_category["CATEGORY_DESCRIPTION"].value_counts(dropna=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### brz_product_catalogue

# CELL ********************

brz_product_catalog.head(10)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_product_catalog.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_product_catalog["COST_PRICE"] = pd.to_numeric(
    brz_product_catalog["COST_PRICE"],
    errors="coerce"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_product_catalog.isna().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

valid_category_ids = set(brz_product_catalog["CATEGORY_ID"])

invalid_category_ids = (
    brz_product_catalog.loc[
        brz_product_catalog["CATEGORY_ID"].notna()
        & ~brz_product_catalog["CATEGORY_ID"].isin(valid_category_ids),
        "CATEGORY_ID"
    ]
    .unique()
)

invalid_category_ids

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_product_catalog.shape

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### brz_seller_account

# CELL ********************

brz_seller_account.head()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_seller_account.info()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_seller_account["BUSINESS_NAME"] = (
    brz_seller_account["BUSINESS_NAME"]
    .str.strip()
    .str.replace(r"\s+", " ", regex=True)
    .str.title()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_seller_account["SELLER_NAME"].value_counts()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_seller_account["SELLER_NAME"] = (
    brz_seller_account["SELLER_NAME"]
    .str.strip()
    .str.replace(r"\s+", " ", regex=True)
    .str.title()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_seller_account["BUSINESS_NAME"].value_counts()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_seller_account["SELLER_NAME"].value_counts()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_seller_account["ACCOUNT_STATUS"].value_counts()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_seller_account["ACCOUNT_STATUS"] = (
    brz_seller_account["ACCOUNT_STATUS"]
    .str.strip()
    .str.replace(r"\s+", " ", regex=True)
    .str.upper()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_seller_account["ACCOUNT_STATUS"].value_counts()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_seller_account.shape

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_seller_account.isnull().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_seller_account["BUSINESS_NAME"] = (
    brz_seller_account["BUSINESS_NAME"]
    .fillna("NA")
    .replace(r"^\s*$", "NA", regex=True)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_seller_account["BUSINESS_NAME"].isna().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### SALES_ORDER

# CELL ********************

brz_sales_order.head()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

processing = [
    "ORDER_STATUS",
    "PAYMENT_METHOD",
    "PAYMENT_STATUS",
]

for column in processing:
    brz_sales_order[column] = (
    brz_sales_order[column]
    .str.strip()
    .str.upper()
    )
    print(column)
    print(brz_sales_order[column].value_counts(dropna=False))
    print()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

shape = brz_sales_order.shape
print(shape)
information = brz_sales_order.info()
print(information)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

amount_columns = [
    "ORDER_VALUE",
    "DISCOUNT_VALUE",
    "TAX_VALUE",
    "FINAL_VALUE"
]

for column in amount_columns:
    brz_sales_order[column] = pd.to_numeric(
        brz_sales_order[column],
        errors="coerce"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

amount_columns = [
    "ORDER_VALUE",
    "DISCOUNT_VALUE",
    "TAX_VALUE",
    "FINAL_VALUE"
]

brz_sales_order[amount_columns].info()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_sales_order.isnull().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# SALES_ORDER CLEANING - ALL STEPS IN ONE CELL
# ==========================================

# 1. Inspect table
print("=== TABLE INFO ===")
brz_sales_order.info()

# 2. Inspect status and method values
processing_columns = [
    "ORDER_STATUS",
    "PAYMENT_METHOD",
    "PAYMENT_STATUS",
    "MODIFIED_AT"
]

print("\n=== VALUE COUNTS BEFORE CLEANING ===")
for column in processing_columns:
    print(f"\n{column}")
    print(brz_sales_order[column].value_counts(dropna=False))

# 3. Normalize order status
brz_sales_order["ORDER_STATUS"] = (
    brz_sales_order["ORDER_STATUS"]
    .str.strip()
    .str.upper()
)

# 4. Normalize payment method
brz_sales_order["PAYMENT_METHOD"] = (
    brz_sales_order["PAYMENT_METHOD"]
    .str.strip()
    .str.upper()
)

# 5. Normalize payment status
brz_sales_order["PAYMENT_STATUS"] = (
    brz_sales_order["PAYMENT_STATUS"]
    .str.strip()
    .str.upper()
)

# 6. Convert order date
brz_sales_order["ORDER_DATE"] = pd.to_datetime(
    brz_sales_order["ORDER_DATE"],
    errors="coerce"
)

# 7. Convert amount columns to numeric
amount_columns = [
    "ORDER_VALUE",
    "DISCOUNT_VALUE",
    "TAX_VALUE",
    "FINAL_VALUE"
]

for column in amount_columns:
    brz_sales_order[column] = pd.to_numeric(
        brz_sales_order[column],
        errors="coerce"
    )

# 8. Check value counts after cleaning
print("\n=== VALUE COUNTS AFTER CLEANING ===")
for column in processing_columns:
    print(f"\n{column}")
    print(brz_sales_order[column].value_counts(dropna=False))

# 9. Check null counts after cleaning
print("\n=== NULL COUNTS AFTER CLEANING ===")
print(brz_sales_order.isna().sum())

# 10. Check invalid amounts
print("\n=== INVALID / NEGATIVE AMOUNTS ===")
invalid_amounts = brz_sales_order[
    (brz_sales_order["ORDER_VALUE"] < 0)
    | (brz_sales_order["DISCOUNT_VALUE"] < 0)
    | (brz_sales_order["TAX_VALUE"] < 0)
    | (brz_sales_order["FINAL_VALUE"] < 0)
]

print(invalid_amounts[
    ["SALES_ORDER_ID", "ORDER_VALUE", "DISCOUNT_VALUE", "TAX_VALUE", "FINAL_VALUE"]
])

# 11. Check missing shopper IDs
print("\n=== MISSING SHOPPER_ID ===")
print(brz_sales_order[
    brz_sales_order["SHOPPER_ID"].isna()
][["SALES_ORDER_ID", "ORDER_REFERENCE", "SHOPPER_ID", "ORDER_DATE"]])

# 12. Check missing order dates
print("\n=== MISSING ORDER_DATE ===")
print(brz_sales_order[
    brz_sales_order["ORDER_DATE"].isna()
][["SALES_ORDER_ID", "ORDER_REFERENCE", "SHOPPER_ID", "ORDER_DATE"]])

# 13. Check missing final values
print("\n=== MISSING FINAL_VALUE ===")
print(brz_sales_order[
    brz_sales_order["FINAL_VALUE"].isna()
][["SALES_ORDER_ID", "ORDER_VALUE", "DISCOUNT_VALUE", "TAX_VALUE", "FINAL_VALUE"]])

# 14. Test final value formula
complete_amounts = brz_sales_order[
    brz_sales_order[
        ["ORDER_VALUE", "DISCOUNT_VALUE", "TAX_VALUE", "FINAL_VALUE"]
    ].notna().all(axis=1)
].copy()

complete_amounts["CALCULATED_FINAL_VALUE"] = (
    complete_amounts["ORDER_VALUE"]
    - complete_amounts["DISCOUNT_VALUE"]
    + complete_amounts["TAX_VALUE"]
)

complete_amounts["DIFFERENCE"] = (
    complete_amounts["FINAL_VALUE"]
    - complete_amounts["CALCULATED_FINAL_VALUE"]
)

print("\n=== FINAL VALUE FORMULA TEST ===")
print(complete_amounts["DIFFERENCE"].describe())

# 15. Fill missing FINAL_VALUE only if formula is correct
# Run this only after confirming DIFFERENCE is 0 for all complete rows.
# brz_sales_order["FINAL_VALUE"] = brz_sales_order["FINAL_VALUE"].fillna(
#     brz_sales_order["ORDER_VALUE"]
#     - brz_sales_order["DISCOUNT_VALUE"]
#     + brz_sales_order["TAX_VALUE"]
# )

# 16. Final verification
print("\n=== FINAL VERIFICATION ===")
print(brz_sales_order[
    ["ORDER_STATUS", "PAYMENT_METHOD", "PAYMENT_STATUS"]
].value_counts(dropna=False))

print("\n=== AMOUNT COLUMN INFO ===")
print(brz_sales_order[amount_columns].info())

print("\n=== FINAL NULL COUNTS ===")
print(brz_sales_order.isna().sum())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# SALES_ORDER - NEXT CLEANING STEPS
# ==========================================

# 1. Standardize PAYMENT_METHOD format
brz_sales_order["PAYMENT_METHOD"] = (
    brz_sales_order["PAYMENT_METHOD"]
    .str.strip()
    .str.upper()
    .str.replace(" ", "_", regex=False)
)

# 2. Verify PAYMENT_METHOD after cleaning
print("=== PAYMENT_METHOD AFTER CLEANING ===")
print(brz_sales_order["PAYMENT_METHOD"].value_counts(dropna=False))

# 3. Inspect rows with negative amounts
invalid_amount_rows = brz_sales_order[
    (brz_sales_order["ORDER_VALUE"] < 0)
    | (brz_sales_order["DISCOUNT_VALUE"] < 0)
    | (brz_sales_order["TAX_VALUE"] < 0)
    | (brz_sales_order["FINAL_VALUE"] < 0)
]

print("\n=== ROWS WITH NEGATIVE AMOUNTS ===")
print(
    invalid_amount_rows[
        [
            "SALES_ORDER_ID",
            "ORDER_REFERENCE",
            "ORDER_VALUE",
            "DISCOUNT_VALUE",
            "TAX_VALUE",
            "FINAL_VALUE"
        ]
    ].head(30)
)

# 4. Count negative values in each amount column
print("\n=== NEGATIVE VALUE COUNTS ===")
for column in ["ORDER_VALUE", "DISCOUNT_VALUE", "TAX_VALUE", "FINAL_VALUE"]:
    negative_count = (brz_sales_order[column] < 0).sum()
    print(f"{column}: {negative_count}")

# 5. Confirm FINAL_VALUE should NOT be filled
# The formula test showed differences are not zero,
# so missing FINAL_VALUE values must remain NaN.
print("\n=== MISSING FINAL_VALUE COUNT ===")
print(brz_sales_order["FINAL_VALUE"].isna().sum())

# 6. Final null check
print("\n=== FINAL NULL COUNTS ===")
print(brz_sales_order.isna().sum())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### SALES_ORDER_LINE

# CELL ********************

brz_sales_order_line.shape

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_sales_order_line.head().T

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_sales_order_line.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# SALES_ORDER_LINE - VALIDATE QUANTITY AND UNIT PRICE
# ==========================================

# 1. Inspect the table
print("=== TABLE INFO ===")
brz_sales_order_line.info()

# 2. Inspect quantity and unit price
print("\n=== QUANTITY VALUE COUNTS ===")
print(brz_sales_order_line["QUANTITY"].value_counts(dropna=False))

print("\n=== UNIT_PRICE SAMPLE VALUES ===")
print(brz_sales_order_line["UNIT_PRICE"].head(20))

# 3. Convert UNIT_PRICE to numeric for validation
brz_sales_order_line["UNIT_PRICE"] = pd.to_numeric(
    brz_sales_order_line["UNIT_PRICE"],
    errors="coerce"
)

# 4. Validate quantity
# Quantity must be greater than 0 and not missing.
invalid_quantity = brz_sales_order_line[
    brz_sales_order_line["QUANTITY"].isna()
    | (brz_sales_order_line["QUANTITY"] <= 0)
]

print("\n=== INVALID QUANTITY ROWS ===")
print(invalid_quantity[
    ["ORDER_LINE_ID", "SALES_ORDER_ID", "PRODUCT_ID", "QUANTITY", "UNIT_PRICE"]
])

print("\nInvalid quantity count:")
print(len(invalid_quantity))

# 5. Remove records with invalid unit price
# Keep only rows where UNIT_PRICE is not null and not negative.
before_removal = len(brz_sales_order_line)

brz_sales_order_line = brz_sales_order_line[
    brz_sales_order_line["UNIT_PRICE"].notna()
    & (brz_sales_order_line["UNIT_PRICE"] >= 0)
].copy()

after_removal = len(brz_sales_order_line)

print("\n=== UNIT PRICE RECORD REMOVAL ===")
print(f"Rows before removal: {before_removal}")
print(f"Rows after removal: {after_removal}")
print(f"Rows removed: {before_removal - after_removal}")

# 6. Final verification
print("\n=== FINAL DTYPES ===")
print(brz_sales_order_line[["QUANTITY", "UNIT_PRICE"]].dtypes)

print("\n=== FINAL NULL COUNTS ===")
print(brz_sales_order_line[["QUANTITY", "UNIT_PRICE"]].isna().sum())

print("\n=== FINAL ROW COUNT ===")
print(len(brz_sales_order_line))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Normalize LINE_STATUS
brz_sales_order_line["LINE_STATUS"] = (
    brz_sales_order_line["LINE_STATUS"]
    .str.strip()
    .str.upper()
)

# Verify LINE_STATUS
print(brz_sales_order_line["LINE_STATUS"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### PAYMENT_TRANSACTION

# CELL ********************

brz_payment_transaction.head().T

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_payment_transaction.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# PAYMENT_TRANSACTION - CONVERT DATE; NORMALIZE STATUS
# ==========================================

# 1. Inspect the table
print("=== TABLE INFO ===")
brz_payment_transaction.info()

# 2. Inspect payment status before cleaning
print("\n=== PAYMENT_STATUS BEFORE CLEANING ===")
print(brz_payment_transaction["PAYMENT_STATUS"].value_counts(dropna=False))

# 3. Convert PAYMENT_DATE
# It is already datetime64[ns], but this ensures it remains a proper date column.
brz_payment_transaction["PAYMENT_DATE"] = pd.to_datetime(
    brz_payment_transaction["PAYMENT_DATE"],
    errors="coerce"
)

# 4. Normalize PAYMENT_STATUS
brz_payment_transaction["PAYMENT_STATUS"] = (
    brz_payment_transaction["PAYMENT_STATUS"]
    .str.strip()
    .str.upper()
)

# 5. Verify payment status after cleaning
print("\n=== PAYMENT_STATUS AFTER CLEANING ===")
print(brz_payment_transaction["PAYMENT_STATUS"].value_counts(dropna=False))

# 6. Verify payment date dtype
print("\n=== PAYMENT_DATE DTYPE ===")
print(brz_payment_transaction["PAYMENT_DATE"].dtype)

# 7. Final null counts
print("\n=== FINAL NULL COUNTS ===")
print(brz_payment_transaction.isna().sum())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# PAYMENT_TRANSACTION - TRANSACTION DATA INSPECTION
# ==========================================

# 1. Inspect PAYMENT_AMOUNT
print("=== PAYMENT_AMOUNT INSPECTION ===")
print(brz_payment_transaction["PAYMENT_AMOUNT"].head(20))

print("\nPAYMENT_AMOUNT dtype:")
print(brz_payment_transaction["PAYMENT_AMOUNT"].dtype)

# Convert temporarily for inspection only
payment_amount_numeric = pd.to_numeric(
    brz_payment_transaction["PAYMENT_AMOUNT"],
    errors="coerce"
)

print("\nPAYMENT_AMOUNT numeric summary:")
print(payment_amount_numeric.describe())

print("\nPAYMENT_AMOUNT values that cannot convert to numeric:")
print(brz_payment_transaction[
    payment_amount_numeric.isna()
    & brz_payment_transaction["PAYMENT_AMOUNT"].notna()
]["PAYMENT_AMOUNT"].value_counts(dropna=False))

print("\nNegative payment amounts:")
print(brz_payment_transaction[
    payment_amount_numeric < 0
][["PAYMENT_ID", "SALES_ORDER_ID", "PAYMENT_AMOUNT", "PAYMENT_STATUS"]])

# 2. Inspect PAYMENT_METHOD
print("\n=== PAYMENT_METHOD INSPECTION ===")
print(brz_payment_transaction["PAYMENT_METHOD"].value_counts(dropna=False))

# 3. Inspect TRANSACTION_REFERENCE
print("\n=== TRANSACTION_REFERENCE INSPECTION ===")
print(brz_payment_transaction["TRANSACTION_REFERENCE"].head(20))

print("\nDuplicate transaction references:")
print(brz_payment_transaction[
    brz_payment_transaction["TRANSACTION_REFERENCE"].duplicated(keep=False)
][["PAYMENT_ID", "SALES_ORDER_ID", "TRANSACTION_REFERENCE"]].head(20))

print("\nDuplicate transaction reference count:")
print(brz_payment_transaction["TRANSACTION_REFERENCE"].duplicated().sum())

# 4. Inspect PAYMENT_DATE
print("\n=== PAYMENT_DATE INSPECTION ===")
print(brz_payment_transaction["PAYMENT_DATE"].dtype)

print("\nPAYMENT_DATE null count:")
print(brz_payment_transaction["PAYMENT_DATE"].isna().sum())

print("\nPAYMENT_DATE minimum and maximum:")
print(brz_payment_transaction["PAYMENT_DATE"].min())
print(brz_payment_transaction["PAYMENT_DATE"].max())

# 5. Inspect PAYMENT_STATUS
print("\n=== PAYMENT_STATUS INSPECTION ===")
print(brz_payment_transaction["PAYMENT_STATUS"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# PAYMENT_TRANSACTION - REQUIRED CLEANING COMPLETE
# ==========================================

# 1. Ensure PAYMENT_DATE is datetime
brz_payment_transaction["PAYMENT_DATE"] = pd.to_datetime(
    brz_payment_transaction["PAYMENT_DATE"],
    errors="coerce"
)

# 2. Normalize PAYMENT_STATUS
brz_payment_transaction["PAYMENT_STATUS"] = (
    brz_payment_transaction["PAYMENT_STATUS"]
    .str.strip()
    .str.upper()
)

# 3. Verify required columns
print("=== PAYMENT_DATE ===")
print(brz_payment_transaction["PAYMENT_DATE"].dtype)
print(brz_payment_transaction["PAYMENT_DATE"].isna().sum())

print("\n=== PAYMENT_STATUS ===")
print(brz_payment_transaction["PAYMENT_STATUS"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### REFUND_TRANSACTION

# CELL ********************

brz_refund_transaction.head().T

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_refund_transaction.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# REFUND_TRANSACTION - VALIDATE REFUND AMOUNTS
# ==========================================

# 1. Inspect the table
print("=== TABLE INFO ===")
brz_refund_transaction.info()

# 2. Inspect refund amount before conversion
print("\n=== REFUND_AMOUNT SAMPLE VALUES ===")
print(brz_refund_transaction["REFUND_AMOUNT"].head(20))

print("\n=== REFUND_AMOUNT DTYPE ===")
print(brz_refund_transaction["REFUND_AMOUNT"].dtype)

# 3. Convert REFUND_AMOUNT to numeric for validation
brz_refund_transaction["REFUND_AMOUNT"] = pd.to_numeric(
    brz_refund_transaction["REFUND_AMOUNT"],
    errors="coerce"
)

# 4. Check refund amount summary
print("\n=== REFUND_AMOUNT SUMMARY ===")
print(brz_refund_transaction["REFUND_AMOUNT"].describe())

# 5. Find invalid refund amounts
# A valid refund amount should not be missing, zero, or negative.
invalid_refund_amounts = brz_refund_transaction[
    brz_refund_transaction["REFUND_AMOUNT"].isna()
    | (brz_refund_transaction["REFUND_AMOUNT"] <= 0)
]

print("\n=== INVALID REFUND AMOUNT ROWS ===")
print(invalid_refund_amounts[
    [
        "REFUND_ID",
        "PAYMENT_ID",
        "SALES_ORDER_ID",
        "REFUND_REFERENCE",
        "REFUND_AMOUNT",
        "REFUND_STATUS"
    ]
])

print("\nInvalid refund amount count:")
print(len(invalid_refund_amounts))

# 6. Final verification
print("\n=== FINAL REFUND_AMOUNT DTYPE ===")
print(brz_refund_transaction["REFUND_AMOUNT"].dtype)

print("\n=== FINAL REFUND_AMOUNT NULL COUNT ===")
print(brz_refund_transaction["REFUND_AMOUNT"].isna().sum())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_refund_transaction["REFUND_STATUS"] = (
    brz_refund_transaction["REFUND_STATUS"]
    .str.strip()
    .str.upper()
)

print(brz_refund_transaction["REFUND_STATUS"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_refund_transaction.isnull().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Convert REFUND_AMOUNT to numeric for validation
brz_refund_transaction["REFUND_AMOUNT"] = pd.to_numeric(
    brz_refund_transaction["REFUND_AMOUNT"],
    errors="coerce"
)

# Find invalid refund amounts
invalid_refund_amounts = brz_refund_transaction[
    brz_refund_transaction["REFUND_AMOUNT"].isna()
    | (brz_refund_transaction["REFUND_AMOUNT"] <= 0)
]

print(invalid_refund_amounts[
    ["REFUND_ID", "REFUND_AMOUNT", "REFUND_STATUS"]
])

print("Invalid refund amount count:")
print(len(invalid_refund_amounts))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# REFUND_TRANSACTION - CHECK INVALID AMOUNTS BY STATUS
# ==========================================

# Create a validation flag
brz_refund_transaction["REFUND_AMOUNT_ISSUE"] = (
    brz_refund_transaction["REFUND_AMOUNT"].isna()
    | (brz_refund_transaction["REFUND_AMOUNT"] <= 0)
)

# Count invalid refund amounts by status
print("=== INVALID REFUND AMOUNTS BY STATUS ===")
print(
    brz_refund_transaction[
        brz_refund_transaction["REFUND_AMOUNT_ISSUE"]
    ]["REFUND_STATUS"]
    .value_counts(dropna=False)
)

# Show status breakdown for missing, zero, and negative amounts
print("\n=== ISSUE TYPE BY STATUS ===")
brz_refund_transaction["ISSUE_TYPE"] = "VALID"

brz_refund_transaction.loc[
    brz_refund_transaction["REFUND_AMOUNT"].isna(),
    "ISSUE_TYPE"
] = "MISSING"

brz_refund_transaction.loc[
    brz_refund_transaction["REFUND_AMOUNT"] == 0,
    "ISSUE_TYPE"
] = "ZERO"

brz_refund_transaction.loc[
    brz_refund_transaction["REFUND_AMOUNT"] < 0,
    "ISSUE_TYPE"
] = "NEGATIVE"

print(
    brz_refund_transaction[
        brz_refund_transaction["REFUND_AMOUNT_ISSUE"]
    ]
    .groupby(["REFUND_STATUS", "ISSUE_TYPE"])
    .size()
    .reset_index(name="COUNT")
)

# Show sample rows for each issue type
print("\n=== MISSING REFUND AMOUNT SAMPLE ===")
print(
    brz_refund_transaction[
        brz_refund_transaction["ISSUE_TYPE"] == "MISSING"
    ][["REFUND_ID", "REFUND_AMOUNT", "REFUND_STATUS"]].head(20)
)

print("\n=== NEGATIVE REFUND AMOUNT SAMPLE ===")
print(
    brz_refund_transaction[
        brz_refund_transaction["ISSUE_TYPE"] == "NEGATIVE"
    ][["REFUND_ID", "REFUND_AMOUNT", "REFUND_STATUS"]].head(20)
)

# Remove the temporary helper columns after inspection
brz_refund_transaction = brz_refund_transaction.drop(
    columns=["REFUND_AMOUNT_ISSUE", "ISSUE_TYPE"]
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print(brz_refund_transaction["REFUND_AMOUNT"].dtype)

print(brz_refund_transaction["REFUND_AMOUNT"].isna().sum())

print((brz_refund_transaction["REFUND_AMOUNT"] <= 0).sum())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### DELIVERY_PACKAGE


# CELL ********************

brz_delivery_package.head().T

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_delivery_package.isnull().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_delivery_package.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# DELIVERY_PACKAGE - INSPECTION
# ==========================================

print("=== PACKAGE_STATUS VALUES ===")
print(brz_delivery_package["PACKAGE_STATUS"].value_counts(dropna=False))

print("\n=== DELIVERY_PARTNER VALUES ===")
print(brz_delivery_package["DELIVERY_PARTNER"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# DELIVERY_PACKAGE - CLEANING
# ==========================================

# 1. Required: Normalize package status
brz_delivery_package["PACKAGE_STATUS"] = (
    brz_delivery_package["PACKAGE_STATUS"]
    .str.strip()
    .str.upper()
)

# 2. Additional: Normalize delivery partner text
brz_delivery_package["DELIVERY_PARTNER"] = (
    brz_delivery_package["DELIVERY_PARTNER"]
    .str.strip()
    .str.title()
)

# 3. Verify normalized values
print("=== PACKAGE_STATUS AFTER CLEANING ===")
print(brz_delivery_package["PACKAGE_STATUS"].value_counts(dropna=False))

print("\n=== DELIVERY_PARTNER AFTER CLEANING ===")
print(brz_delivery_package["DELIVERY_PARTNER"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# DELIVERY_PACKAGE - STATUS AND PARTNER CLEANING
# ==========================================

# 1. Normalize PACKAGE_STATUS
brz_delivery_package["PACKAGE_STATUS"] = (
    brz_delivery_package["PACKAGE_STATUS"]
    .str.strip()
    .str.upper()
    .str.replace(" ", "_", regex=False)
    .replace("", np.nan)
)

# 2. Normalize DELIVERY_PARTNER
brz_delivery_package["DELIVERY_PARTNER"] = (
    brz_delivery_package["DELIVERY_PARTNER"]
    .str.strip()
    .str.title()
    .replace({
        "Bluedart": "Blue Dart",
        "Dtdc": "DTDC"
    })
    .replace("", np.nan)
)

# 3. Verify results
print("=== PACKAGE_STATUS AFTER CLEANING ===")
print(brz_delivery_package["PACKAGE_STATUS"].value_counts(dropna=False))

print("\n=== DELIVERY_PARTNER AFTER CLEANING ===")
print(brz_delivery_package["DELIVERY_PARTNER"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# DELIVERY_PACKAGE - REMOVE TRAILING SPACES
# ==========================================

text_columns = [
    "PACKAGE_REFERENCE",
    "DELIVERY_PARTNER",
    "TRACKING_REFERENCE",
    "PACKAGE_STATUS",
    "SOURCE_FILE_NAME"
]

for col in text_columns:
    brz_delivery_package[col] = brz_delivery_package[col].str.strip()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_delivery_package.isnull().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Delivery event

# CELL ********************

brz_delivery_event.head().T

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_delivery_event.isnull().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# DELIVERY_EVENT - INSPECTION
# ==========================================

print("=== TABLE INFO ===")
brz_delivery_event.info()

print("\n=== EVENT_TYPE VALUES ===")
print(brz_delivery_event["EVENT_TYPE"].value_counts(dropna=False))

print("\n=== EVENT_CITY VALUES ===")
print(brz_delivery_event["EVENT_CITY"].value_counts(dropna=False))

print("\n=== EVENT_STATE VALUES ===")
print(brz_delivery_event["EVENT_STATE"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Likely required: normalize event type
brz_delivery_event["EVENT_TYPE"] = (
    brz_delivery_event["EVENT_TYPE"]
    .str.strip()
    .str.upper()
)

# Likely additional: normalize city text
brz_delivery_event["EVENT_CITY"] = (
    brz_delivery_event["EVENT_CITY"]
    .str.strip()
    .str.title()
)

brz_delivery_event["EVENT_STATE"] = (
    brz_delivery_event["EVENT_CITY"]
    .str.strip()
    .str.title()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("\n=== EVENT_TYPE VALUES ===")
print(brz_delivery_event["EVENT_TYPE"].value_counts(dropna=False))

print("\n=== EVENT_CITY VALUES ===")
print(brz_delivery_event["EVENT_CITY"].value_counts(dropna=False))

print("\n=== EVENT_STATE VALUES ===")
print(brz_delivery_event["EVENT_STATE"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_delivery_event.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Shopping cart

# CELL ********************

brz_shopping_cart.head().T

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_shopping_cart.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# SHOPPING_CART - INSPECTION
# ==========================================

print("=== CART_STATUS VALUES ===")
print(brz_shopping_cart["CART_STATUS"].value_counts(dropna=False))

print("\n=== CART_VALUE INFO ===")
print(brz_shopping_cart["CART_VALUE"].info())

print("\n=== CART_VALUE SAMPLE ===")
print(brz_shopping_cart["CART_VALUE"].head(20))

print("\n=== CART_VALUE UNIQUE VALUES ===")
print(brz_shopping_cart["CART_VALUE"].unique())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# SHOPPING_CART - REMOVE TRAILING SPACES
# ==========================================

text_columns = [
    "CART_STATUS",
    "SOURCE_FILE_NAME"
]

for col in text_columns:
    brz_shopping_cart[col] = brz_shopping_cart[col].str.strip()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("=== CART_STATUS VALUES ===")
print(brz_shopping_cart["CART_STATUS"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# SHOPPING_CART - NORMALIZE CART_STATUS
# ==========================================

brz_shopping_cart["CART_STATUS"] = (
    brz_shopping_cart["CART_STATUS"]
    .str.strip()
    .str.upper()
)

# Verify
print(brz_shopping_cart["CART_STATUS"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# SHOPPING_CART - VALIDATE CART_VALUE
# ==========================================

# Convert to numeric without changing the original column yet
cart_value_numeric = pd.to_numeric(
    brz_shopping_cart["CART_VALUE"],
    errors="coerce"
)

print("=== CART_VALUE VALIDATION ===")
print(f"Total rows: {len(brz_shopping_cart)}")
print(f"Null values: {brz_shopping_cart['CART_VALUE'].isna().sum()}")
print(f"Non-numeric values: {cart_value_numeric.isna().sum() - brz_shopping_cart['CART_VALUE'].isna().sum()}")
print(f"Negative values: {(cart_value_numeric < 0).sum()}")
print(f"Zero values: {(cart_value_numeric == 0).sum()}")
print(f"Positive values: {(cart_value_numeric > 0).sum()}")

print("\n=== NEGATIVE CART_VALUE ROWS ===")
print(brz_shopping_cart.loc[cart_value_numeric < 0, ["CART_ID", "CART_STATUS", "TOTAL_ITEMS", "CART_VALUE"]])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# SHOPPING_CART - HANDLE INVALID CART_VALUE
# ==========================================

# Set negative cart values to NaN
brz_shopping_cart.loc[
    brz_shopping_cart["CART_VALUE"] < 0,
    "CART_VALUE"
] = np.nan

# Verify
print("=== CART_VALUE AFTER FIX ===")
print(f"Null values: {brz_shopping_cart['CART_VALUE'].isna().sum()}")
print(f"Negative values: {(brz_shopping_cart['CART_VALUE'] < 0).sum()}")
print(f"Zero values: {(brz_shopping_cart['CART_VALUE'] == 0).sum()}")
print(f"Positive values: {(brz_shopping_cart['CART_VALUE'] > 0).sum()}")


# Check zero-value carts
print(
    brz_shopping_cart.loc[
        brz_shopping_cart["CART_VALUE"] == 0,
        ["CART_ID", "CART_STATUS", "TOTAL_ITEMS", "CART_VALUE"]
    ]
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Check unusually high cart values
print(
    brz_shopping_cart.loc[
        brz_shopping_cart["CART_VALUE"] >= 100000,
        ["CART_ID", "CART_STATUS", "TOTAL_ITEMS", "CART_VALUE"]
    ]
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### cart_item

# CELL ********************

brz_cart_item.head().T

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_cart_item.isnull().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_cart_item.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# CART_ITEM - INSPECTION
# ==========================================

print("=== QUANTITY VALIDATION ===")
print(f"Null values: {brz_cart_item['QUANTITY'].isna().sum()}")
print(f"Negative values: {(brz_cart_item['QUANTITY'] < 0).sum()}")
print(f"Zero values: {(brz_cart_item['QUANTITY'] == 0).sum()}")
print(f"Positive values: {(brz_cart_item['QUANTITY'] > 0).sum()}")

print("\n=== QUANTITY VALUE COUNTS ===")
print(brz_cart_item["QUANTITY"].value_counts(dropna=False).head(20))

print("\n=== UNIT_PRICE SAMPLE ===")
print(brz_cart_item["UNIT_PRICE"].head(20))

print("\n=== UNIT_PRICE UNIQUE VALUES ===")
print(brz_cart_item["UNIT_PRICE"].unique())


# ==========================================
# CART_ITEM - CONVERT UNIT_PRICE
# ==========================================

brz_cart_item["UNIT_PRICE"] = pd.to_numeric(
    brz_cart_item["UNIT_PRICE"],
    errors="coerce"
)

# Verify dtype
print(brz_cart_item["UNIT_PRICE"].dtype)



# ==========================================
# CART_ITEM - VALIDATE UNIT_PRICE
# ==========================================

print("=== UNIT_PRICE VALIDATION ===")
print(f"Total rows: {len(brz_cart_item)}")
print(f"Null values: {brz_cart_item['UNIT_PRICE'].isna().sum()}")
print(f"Negative values: {(brz_cart_item['UNIT_PRICE'] < 0).sum()}")
print(f"Zero values: {(brz_cart_item['UNIT_PRICE'] == 0).sum()}")
print(f"Positive values: {(brz_cart_item['UNIT_PRICE'] > 0).sum()}")

print("\n=== NEGATIVE UNIT_PRICE ROWS ===")
print(
    brz_cart_item.loc[
        brz_cart_item["UNIT_PRICE"] < 0,
        ["CART_ITEM_ID", "CART_ID", "PRODUCT_ID", "QUANTITY", "UNIT_PRICE"]
    ]
)

print("\n=== ZERO UNIT_PRICE ROWS ===")
print(
    brz_cart_item.loc[
        brz_cart_item["UNIT_PRICE"] == 0,
        ["CART_ITEM_ID", "CART_ID", "PRODUCT_ID", "QUANTITY", "UNIT_PRICE"]
    ]
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# CART_ITEM - HANDLE INVALID UNIT_PRICE
# ==========================================

# Set negative unit prices to NaN
brz_cart_item.loc[
    brz_cart_item["UNIT_PRICE"] < 0,
    "UNIT_PRICE"
] = np.nan

# Verify
print("=== UNIT_PRICE AFTER FIX ===")
print(f"Null values: {brz_cart_item['UNIT_PRICE'].isna().sum()}")
print(f"Negative values: {(brz_cart_item['UNIT_PRICE'] < 0).sum()}")
print(f"Zero values: {(brz_cart_item['UNIT_PRICE'] == 0).sum()}")
print(f"Positive values: {(brz_cart_item['UNIT_PRICE'] > 0).sum()}")

# ==========================================
# CART_ITEM - INSPECT SUSPICIOUS QUANTITY
# ==========================================

print("=== QUANTITY = 255 ROWS ===")
print(
    brz_cart_item.loc[
        brz_cart_item["QUANTITY"] == 255,
        ["CART_ITEM_ID", "CART_ID", "PRODUCT_ID", "SELLER_ID", "QUANTITY", "UNIT_PRICE"]
    ]
)

print("\n=== QUANTITY = 0 ROWS ===")
print(
    brz_cart_item.loc[
        brz_cart_item["QUANTITY"] == 0,
        ["CART_ITEM_ID", "CART_ID", "PRODUCT_ID", "SELLER_ID", "QUANTITY", "UNIT_PRICE"]
    ]
)

# ==========================================
# CART_ITEM - HANDLE PLACEHOLDER QUANTITY
# ==========================================

# Set suspicious quantity 255 to NaN
brz_cart_item.loc[
    brz_cart_item["QUANTITY"] == 255,
    "QUANTITY"
] = np.nan

# Verify
print("=== QUANTITY AFTER FIX ===")
print(f"Null values: {brz_cart_item['QUANTITY'].isna().sum()}")
print(f"Negative values: {(brz_cart_item['QUANTITY'] < 0).sum()}")
print(f"Zero values: {(brz_cart_item['QUANTITY'] == 0).sum()}")
print(f"Positive values: {(brz_cart_item['QUANTITY'] > 0).sum()}")

print("\n=== REMAINING QUANTITY = 255 ROWS ===")
print(
    brz_cart_item.loc[
        brz_cart_item["QUANTITY"] == 255,
        ["CART_ITEM_ID", "CART_ID", "PRODUCT_ID", "QUANTITY"]
    ]
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### product_Review

# CELL ********************

brz_product_review.head()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_product_review.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("null value")
brz_product_review.isnull().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# PRODUCT_REVIEW - INSPECTION
# ==========================================

print("=== RATING_SCORE VALUES ===")
print(brz_product_review["RATING_SCORE"].value_counts(dropna=False).sort_index())

print("\n=== REVIEW_STATUS VALUES ===")
print(brz_product_review["REVIEW_STATUS"].value_counts(dropna=False))

print("\n=== VERIFIED_PURCHASE VALUES ===")
print(brz_product_review["VERIFIED_PURCHASE"].value_counts(dropna=False))

print("\n=== REVIEW_TITLE SAMPLE ===")
print(brz_product_review["REVIEW_TITLE"].head(20))

print("\n=== REVIEW_TEXT SAMPLE ===")
print(brz_product_review["REVIEW_TEXT"].head(20))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# PRODUCT_REVIEW - NORMALIZE REVIEW_STATUS
# ==========================================

brz_product_review["REVIEW_STATUS"] = (
    brz_product_review["REVIEW_STATUS"]
    .str.strip()
    .str.upper()
    .replace("", np.nan)
)

# Verify
print(brz_product_review["REVIEW_STATUS"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# PRODUCT_REVIEW - CLEANING
# ==========================================

# 1. Normalize REVIEW_STATUS
brz_product_review["REVIEW_STATUS"] = (
    brz_product_review["REVIEW_STATUS"]
    .str.strip()
    .str.upper()
    .replace("", np.nan)
)

# 2. Keep only valid RATING_SCORE values from 1 to 5
brz_product_review.loc[
    ~brz_product_review["RATING_SCORE"].between(1, 5),
    "RATING_SCORE"
] = np.nan

# 3. Remove leading and trailing spaces from review text
brz_product_review["REVIEW_TITLE"] = (
    brz_product_review["REVIEW_TITLE"]
    .str.strip()
)

brz_product_review["REVIEW_TEXT"] = (
    brz_product_review["REVIEW_TEXT"]
    .str.strip()
)

# 5. Verify results
print("=== REVIEW_STATUS ===")
print(brz_product_review["REVIEW_STATUS"].value_counts(dropna=False))

print("\n=== RATING_SCORE ===")
print(brz_product_review["RATING_SCORE"].value_counts(dropna=False).sort_index())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### PROMOTION_CAMPAIGN

# CELL ********************

brz_promotion_campaign.head()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_promotion_campaign.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# PROMOTION_CAMPAIGN - INSPECTION
# ==========================================

print("=== CAMPAIGN_TYPE VALUES ===")
print(brz_promotion_campaign["CAMPAIGN_TYPE"].value_counts(dropna=False))

print("\n=== DISCOUNT_TYPE VALUES ===")
print(brz_promotion_campaign["DISCOUNT_TYPE"].value_counts(dropna=False))

print("\n=== CAMPAIGN_STATUS VALUES ===")
print(brz_promotion_campaign["CAMPAIGN_STATUS"].value_counts(dropna=False))

print("\n=== START_DATE SAMPLE ===")
print(brz_promotion_campaign["START_DATE"].head(10))

print("\n=== END_DATE SAMPLE ===")
print(brz_promotion_campaign["END_DATE"].head(10))

print("\n=== NUMERIC COLUMNS SAMPLE ===")
print(
    brz_promotion_campaign[
        ["DISCOUNT_VALUE", "MINIMUM_ORDER_VALUE", "MAXIMUM_DISCOUNT"]
    ].head(20)
)

print("\n=== NUMERIC COLUMN UNIQUE VALUES ===")
for col in ["DISCOUNT_VALUE", "MINIMUM_ORDER_VALUE", "MAXIMUM_DISCOUNT"]:
    print(f"\n{col}:")
    print(brz_promotion_campaign[col].unique())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# PROMOTION_CAMPAIGN - NORMALIZE CAMPAIGN_TYPE
# ==========================================

brz_promotion_campaign["CAMPAIGN_TYPE"] = (
    brz_promotion_campaign["CAMPAIGN_TYPE"]
    .str.strip()
    .str.upper()
    .replace("", np.nan)
)

# Verify
print(brz_promotion_campaign["CAMPAIGN_TYPE"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# PROMOTION_CAMPAIGN - NORMALIZE DISCOUNT_TYPE
# ==========================================

brz_promotion_campaign["DISCOUNT_TYPE"] = (
    brz_promotion_campaign["DISCOUNT_TYPE"]
    .str.strip()
    .str.upper()
    .str.replace(" ", "_", regex=False)
    .replace({
        "FIXED": "FIXED_AMOUNT",
        "FLAT": "FIXED_AMOUNT"
    })
    .replace("", np.nan)
)

# Verify
print(brz_promotion_campaign["DISCOUNT_TYPE"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# PROMOTION_CAMPAIGN - NORMALIZE CAMPAIGN_STATUS
# ==========================================

brz_promotion_campaign["CAMPAIGN_STATUS"] = (
    brz_promotion_campaign["CAMPAIGN_STATUS"]
    .str.strip()
    .str.upper()
    .replace("", np.nan)
)

# Verify
print(brz_promotion_campaign["CAMPAIGN_STATUS"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# PROMOTION_CAMPAIGN - CONVERT DATES
# ==========================================

brz_promotion_campaign["START_DATE"] = pd.to_datetime(
    brz_promotion_campaign["START_DATE"],
    errors="coerce"
)

brz_promotion_campaign["END_DATE"] = pd.to_datetime(
    brz_promotion_campaign["END_DATE"],
    errors="coerce"
)

# Verify
print(brz_promotion_campaign[["START_DATE", "END_DATE"]].dtypes)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# PROMOTION_CAMPAIGN - CONVERT NUMERIC COLUMNS
# ==========================================

numeric_columns = [
    "DISCOUNT_VALUE",
    "MINIMUM_ORDER_VALUE",
    "MAXIMUM_DISCOUNT"
]

for col in numeric_columns:
    brz_promotion_campaign[col] = pd.to_numeric(
        brz_promotion_campaign[col],
        errors="coerce"
    )

# Set obvious placeholder values to NaN
for col in numeric_columns:
    brz_promotion_campaign.loc[
        brz_promotion_campaign[col] == 999999.99,
        col
    ] = np.nan

# Set negative values to NaN
for col in numeric_columns:
    brz_promotion_campaign.loc[
        brz_promotion_campaign[col] < 0,
        col
    ] = np.nan

# Verify
for col in numeric_columns:
    print(f"\n=== {col} VALIDATION ===")
    print(f"Null values: {brz_promotion_campaign[col].isna().sum()}")
    print(f"Negative values: {(brz_promotion_campaign[col] < 0).sum()}")
    print(f"Zero values: {(brz_promotion_campaign[col] == 0).sum()}")
    print(f"Positive values: {(brz_promotion_campaign[col] > 0).sum()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Check percentage discounts greater than 100
print(
    brz_promotion_campaign.loc[
        (brz_promotion_campaign["DISCOUNT_TYPE"] == "PERCENTAGE")
        & (brz_promotion_campaign["DISCOUNT_VALUE"] > 100),
        [
            "CAMPAIGN_ID",
            "CAMPAIGN_NAME",
            "DISCOUNT_TYPE",
            "DISCOUNT_VALUE",
            "MAXIMUM_DISCOUNT"
        ]
    ]
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# PROMOTION_CAMPAIGN - FIX INVALID PERCENTAGE
# ==========================================

brz_promotion_campaign.loc[
    (brz_promotion_campaign["DISCOUNT_TYPE"] == "PERCENTAGE")
    & (brz_promotion_campaign["DISCOUNT_VALUE"] > 100),
    "DISCOUNT_VALUE"
] = np.nan

# Verify
print("=== INVALID PERCENTAGE DISCOUNTS AFTER FIX ===")
print(
    brz_promotion_campaign.loc[
        (brz_promotion_campaign["DISCOUNT_TYPE"] == "PERCENTAGE")
        & (brz_promotion_campaign["DISCOUNT_VALUE"] > 100),
        [
            "CAMPAIGN_ID",
            "CAMPAIGN_NAME",
            "DISCOUNT_TYPE",
            "DISCOUNT_VALUE",
            "MAXIMUM_DISCOUNT"
        ]
    ]
)

print("\n=== DISCOUNT_VALUE VALIDATION ===")
print(f"Null values: {brz_promotion_campaign['DISCOUNT_VALUE'].isna().sum()}")
print(f"Zero values: {(brz_promotion_campaign['DISCOUNT_VALUE'] == 0).sum()}")
print(f"Positive values: {(brz_promotion_campaign['DISCOUNT_VALUE'] > 0).sum()}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Coupon usage

# CELL ********************

brz_coupon_usage.head()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_coupon_usage.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_coupon_usage.isnull().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# COUPON_USAGE - INSPECTION
# ==========================================

print("=== COUPON_CODE VALUES ===")
print(brz_coupon_usage["COUPON_CODE"].value_counts(dropna=False))

print("\n=== DISCOUNT_RECEIVED SAMPLE ===")
print(brz_coupon_usage["DISCOUNT_RECEIVED"].head(20))

print("\n=== DISCOUNT_RECEIVED UNIQUE VALUES ===")
print(brz_coupon_usage["DISCOUNT_RECEIVED"].unique())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Remove leading and trailing spaces from coupon code
brz_coupon_usage["COUPON_CODE"] = (
    brz_coupon_usage["COUPON_CODE"]
    .str.strip()
)

# Convert discount received to numeric
brz_coupon_usage["DISCOUNT_RECEIVED"] = pd.to_numeric(
    brz_coupon_usage["DISCOUNT_RECEIVED"],
    errors="coerce"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# COUPON_USAGE - VALIDATE DISCOUNT_RECEIVED
# ==========================================

print("=== DISCOUNT_RECEIVED VALIDATION ===")
print(f"Total rows: {len(brz_coupon_usage)}")
print(f"Null values: {brz_coupon_usage['DISCOUNT_RECEIVED'].isna().sum()}")
print(f"Negative values: {(brz_coupon_usage['DISCOUNT_RECEIVED'] < 0).sum()}")
print(f"Zero values: {(brz_coupon_usage['DISCOUNT_RECEIVED'] == 0).sum()}")
print(f"Positive values: {(brz_coupon_usage['DISCOUNT_RECEIVED'] > 0).sum()}")

print("\n=== NEGATIVE DISCOUNT ROWS ===")
print(
    brz_coupon_usage.loc[
        brz_coupon_usage["DISCOUNT_RECEIVED"] < 0,
        [
            "COUPON_USAGE_ID",
            "CAMPAIGN_ID",
            "SHOPPER_ID",
            "SALES_ORDER_ID",
            "COUPON_CODE",
            "DISCOUNT_RECEIVED"
        ]
    ]
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# COUPON_USAGE - HANDLE INVALID DISCOUNT
# ==========================================

# Set negative discount values to NaN
brz_coupon_usage.loc[
    brz_coupon_usage["DISCOUNT_RECEIVED"] < 0,
    "DISCOUNT_RECEIVED"
] = np.nan

# Verify
print("=== DISCOUNT_RECEIVED AFTER FIX ===")
print(f"Null values: {brz_coupon_usage['DISCOUNT_RECEIVED'].isna().sum()}")
print(f"Negative values: {(brz_coupon_usage['DISCOUNT_RECEIVED'] < 0).sum()}")
print(f"Zero values: {(brz_coupon_usage['DISCOUNT_RECEIVED'] == 0).sum()}")
print(f"Positive values: {(brz_coupon_usage['DISCOUNT_RECEIVED'] > 0).sum()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Return request

# CELL ********************

brz_return_request.head()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_return_request.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_return_request.isnull().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_return_request.head()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# RETURN_REQUEST - VALIDATE REFUND_AMOUNT
# ==========================================

print("=== REFUND_AMOUNT VALIDATION ===")
print(f"Total rows: {len(brz_return_request)}")
print(f"Null values: {brz_return_request['REFUND_AMOUNT'].isna().sum()}")
print(f"Negative values: {(brz_return_request['REFUND_AMOUNT'] < 0).sum()}")
print(f"Zero values: {(brz_return_request['REFUND_AMOUNT'] == 0).sum()}")
print(f"Positive values: {(brz_return_request['REFUND_AMOUNT'] > 0).sum()}")

print("\n=== NEGATIVE REFUND ROWS ===")
print(
    brz_return_request.loc[
        brz_return_request["REFUND_AMOUNT"] < 0,
        [
            "RETURN_ID",
            "RETURN_STATUS",
            "REFUND_AMOUNT"
        ]
    ]
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# RETURN_REQUEST - HANDLE INVALID REFUND_AMOUNT
# ==========================================

# Set negative refund amounts to NaN
brz_return_request.loc[
    brz_return_request["REFUND_AMOUNT"] < 0,
    "REFUND_AMOUNT"
] = np.nan

# Verify
print("=== REFUND_AMOUNT AFTER FIX ===")
print(f"Null values: {brz_return_request['REFUND_AMOUNT'].isna().sum()}")
print(f"Negative values: {(brz_return_request['REFUND_AMOUNT'] < 0).sum()}")
print(f"Zero values: {(brz_return_request['REFUND_AMOUNT'] == 0).sum()}")
print(f"Positive values: {(brz_return_request['REFUND_AMOUNT'] > 0).sum()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Normalize return reason
brz_return_request["RETURN_REASON"] = (
    brz_return_request["RETURN_REASON"]
    .str.strip()
    .str.upper()
)

# Normalize return status
brz_return_request["RETURN_STATUS"] = (
    brz_return_request["RETURN_STATUS"]
    .str.strip()
    .str.upper()
)

# Convert refund amount to numeric
brz_return_request["REFUND_AMOUNT"] = pd.to_numeric(
    brz_return_request["REFUND_AMOUNT"],
    errors="coerce"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("=== RETURN_REASON AFTER CLEANING ===")
print(brz_return_request["RETURN_REASON"].value_counts(dropna=False))

print("\n=== RETURN_STATUS AFTER CLEANING ===")
print(brz_return_request["RETURN_STATUS"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Stock balance

# CELL ********************

# ==========================================
# STOCK_BALANCE - INSPECTION
# ==========================================

print("=== TABLE INFO ===")
brz_stock_balance.info()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


print("\n=== SAMPLE ROWS ===")
print(brz_stock_balance.head(20))



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("\n=== NULL VALUES ===")
print(brz_stock_balance.isna().sum())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# STOCK_BALANCE - CONVERT LAST_RESTOCK_DATE
# ==========================================

brz_stock_balance["LAST_RESTOCK_DATE"] = pd.to_datetime(
    brz_stock_balance["LAST_RESTOCK_DATE"],
    errors="coerce"
)

# Verify
print(brz_stock_balance["LAST_RESTOCK_DATE"].dtype)
print(brz_stock_balance["LAST_RESTOCK_DATE"].isna().sum())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# STOCK_BALANCE - VALIDATE QUANTITY COLUMNS
# ==========================================

quantity_columns = [
    "AVAILABLE_UNITS",
    "RESERVED_UNITS",
    "DAMAGED_UNITS",
    "REORDER_LEVEL"
]

for col in quantity_columns:
    print(f"\n=== {col} VALIDATION ===")
    print(f"Null values: {brz_stock_balance[col].isna().sum()}")
    print(f"Negative values: {(brz_stock_balance[col] < 0).sum()}")
    print(f"Zero values: {(brz_stock_balance[col] == 0).sum()}")
    print(f"Positive values: {(brz_stock_balance[col] > 0).sum()}")
    print(f"Minimum: {brz_stock_balance[col].min()}")
    print(f"Maximum: {brz_stock_balance[col].max()}")

print("\n=== NEGATIVE OR PLACEHOLDER ROWS ===")
print(
    brz_stock_balance.loc[
        (brz_stock_balance[quantity_columns] < 0).any(axis=1)
        | (brz_stock_balance[quantity_columns] == 255).any(axis=1)
        | (brz_stock_balance[quantity_columns] == 999999.99).any(axis=1),
        ["STOCK_ID", "PRODUCT_ID", "STORAGE_SITE_ID"] + quantity_columns
    ]
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# STOCK_BALANCE - HANDLE INVALID QUANTITIES
# ==========================================

quantity_columns = [
    "AVAILABLE_UNITS",
    "RESERVED_UNITS",
    "DAMAGED_UNITS",
    "REORDER_LEVEL"
]

for col in quantity_columns:
    # Set negative values to NaN
    brz_stock_balance.loc[
        brz_stock_balance[col] < 0,
        col
    ] = np.nan

    # Set obvious placeholder values to NaN
    brz_stock_balance.loc[
        brz_stock_balance[col].isin([255, 999999.99]),
        col
    ] = np.nan

# Verify
for col in quantity_columns:
    print(f"\n=== {col} AFTER FIX ===")
    print(f"Null values: {brz_stock_balance[col].isna().sum()}")
    print(f"Negative values: {(brz_stock_balance[col] < 0).sum()}")
    print(f"Zero values: {(brz_stock_balance[col] == 0).sum()}")
    print(f"Positive values: {(brz_stock_balance[col] > 0).sum()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Stock movement

# CELL ********************

brz_stock_movement.head()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_stock_movement.info()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

brz_stock_movement.isnull().sum()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# STOCK_MOVEMENT - INSPECTION
# ==========================================

print("=== MOVEMENT_TYPE VALUES ===")
print(brz_stock_movement["MOVEMENT_TYPE"].value_counts(dropna=False))

print("\n=== QUANTITY VALIDATION ===")
print(f"Null values: {brz_stock_movement['QUANTITY'].isna().sum()}")
print(f"Negative values: {(brz_stock_movement['QUANTITY'] < 0).sum()}")
print(f"Zero values: {(brz_stock_movement['QUANTITY'] == 0).sum()}")
print(f"Positive values: {(brz_stock_movement['QUANTITY'] > 0).sum()}")
print(f"Minimum: {brz_stock_movement['QUANTITY'].min()}")
print(f"Maximum: {brz_stock_movement['QUANTITY'].max()}")

print("\n=== PREVIOUS_BALANCE VALIDATION ===")
print(f"Null values: {brz_stock_movement['PREVIOUS_BALANCE'].isna().sum()}")
print(f"Negative values: {(brz_stock_movement['PREVIOUS_BALANCE'] < 0).sum()}")
print(f"Zero values: {(brz_stock_movement['PREVIOUS_BALANCE'] == 0).sum()}")
print(f"Positive values: {(brz_stock_movement['PREVIOUS_BALANCE'] > 0).sum()}")
print(f"Minimum: {brz_stock_movement['PREVIOUS_BALANCE'].min()}")
print(f"Maximum: {brz_stock_movement['PREVIOUS_BALANCE'].max()}")

print("\n=== CURRENT_BALANCE VALIDATION ===")
print(f"Null values: {brz_stock_movement['CURRENT_BALANCE'].isna().sum()}")
print(f"Negative values: {(brz_stock_movement['CURRENT_BALANCE'] < 0).sum()}")
print(f"Zero values: {(brz_stock_movement['CURRENT_BALANCE'] == 0).sum()}")
print(f"Positive values: {(brz_stock_movement['CURRENT_BALANCE'] > 0).sum()}")
print(f"Minimum: {brz_stock_movement['CURRENT_BALANCE'].min()}")
print(f"Maximum: {brz_stock_movement['CURRENT_BALANCE'].max()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# STOCK_MOVEMENT - CHECK PLACEHOLDER VALUES
# ==========================================

numeric_columns = [
    "QUANTITY",
    "PREVIOUS_BALANCE",
    "CURRENT_BALANCE"
]

for col in numeric_columns:
    print(f"\n=== {col} PLACEHOLDER CHECK ===")
    print(brz_stock_movement[col].value_counts(dropna=False).head(20))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# STOCK_MOVEMENT - NORMALIZE MOVEMENT_TYPE
# ==========================================

brz_stock_movement["MOVEMENT_TYPE"] = (
    brz_stock_movement["MOVEMENT_TYPE"]
    .str.strip()
    .str.upper()
    .replace("", np.nan)
)

# Verify
print(brz_stock_movement["MOVEMENT_TYPE"].value_counts(dropna=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# STOCK_MOVEMENT - HANDLE PLACEHOLDER VALUES
# ==========================================

numeric_columns = [
    "QUANTITY",
    "PREVIOUS_BALANCE",
    "CURRENT_BALANCE"
]

for col in numeric_columns:
    brz_stock_movement.loc[
        brz_stock_movement[col] == 255,
        col
    ] = np.nan

# Verify
for col in numeric_columns:
    print(f"\n=== {col} AFTER FIX ===")
    print(f"Null values: {brz_stock_movement[col].isna().sum()}")
    print(f"Negative values: {(brz_stock_movement[col] < 0).sum()}")
    print(f"Zero values: {(brz_stock_movement[col] == 0).sum()}")
    print(f"Positive values: {(brz_stock_movement[col] > 0).sum()}")
    print(f"Maximum: {brz_stock_movement[col].max()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# STOCK_MOVEMENT - CLEAN REFERENCE_CODE
# ==========================================

brz_stock_movement["REFERENCE_CODE"] = (
    brz_stock_movement["REFERENCE_CODE"]
    .str.strip()
)

# Verify no leading or trailing spaces remain
remaining = (
    brz_stock_movement["REFERENCE_CODE"]
    .astype("string")
    .str.contains(r"^\s|\s$", na=False)
    .sum()
)

print(f"REFERENCE_CODE: {remaining} values with leading/trailing spaces")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================
# STOCK_MOVEMENT - CLEANING
# ==========================================

# 1. Normalize movement type
brz_stock_movement["MOVEMENT_TYPE"] = (
    brz_stock_movement["MOVEMENT_TYPE"]
    .str.strip()
    .str.upper()
    .replace("", np.nan)
)

# 2. Set placeholder values to NaN
numeric_columns = [
    "QUANTITY",
    "PREVIOUS_BALANCE",
    "CURRENT_BALANCE"
]

for col in numeric_columns:
    brz_stock_movement.loc[
        brz_stock_movement[col] == 255,
        col
    ] = np.nan

# 3. Clean reference code
brz_stock_movement["REFERENCE_CODE"] = (
    brz_stock_movement["REFERENCE_CODE"]
    .str.strip()
)

# 4. Verify results
print("=== MOVEMENT_TYPE ===")
print(brz_stock_movement["MOVEMENT_TYPE"].value_counts(dropna=False))

for col in numeric_columns:
    print(f"\n=== {col} ===")
    print(f"Null values: {brz_stock_movement[col].isna().sum()}")
    print(f"Negative values: {(brz_stock_movement[col] < 0).sum()}")
    print(f"Zero values: {(brz_stock_movement[col] == 0).sum()}")
    print(f"Positive values: {(brz_stock_movement[col] > 0).sum()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### converting into silver delta tables


# CELL ********************

# ==========================================
# BRONZE TO SILVER - CREATE OR REPLACE TABLES
# ==========================================

silver_tables = {
    "silver_brand_master": brz_brand_master,
    "silver_cart_item": brz_cart_item,
    "silver_coupon_usage": brz_coupon_usage,
    "silver_delivery_event": brz_delivery_event,
    "silver_delivery_package": brz_delivery_package,
    "silver_payment_transaction": brz_payment_transaction,
    "silver_product_catalog": brz_product_catalog,
    "silver_product_category": brz_product_category,
    "silver_product_review": brz_product_review,
    "silver_promotion_campaign": brz_promotion_campaign,
    "silver_refund_transaction": brz_refund_transaction,
    "silver_return_request": brz_return_request,
    "silver_sales_order": brz_sales_order,
    "silver_sales_order_line": brz_sales_order_line,
    "silver_seller_account": brz_seller_account,
    "silver_shopper_location": brz_shopper_location,
    "silver_shopper_profile": brz_shopper_profile,
    "silver_shopping_cart": brz_shopping_cart,
    "silver_stock_balance": brz_stock_balance,
    "silver_stock_movement": brz_stock_movement
}

silver_lakehouse = "LH_ECOM_SILVER"

for table_name, pandas_df in silver_tables.items():

    full_table_name = f"{silver_lakehouse}.dbo.{table_name}"

    # Check whether the Silver Delta table already exists
    table_exists = spark.catalog.tableExists(full_table_name)

    if table_exists:
        print(f"Table already exists: {full_table_name}")
        print("Replacing existing Silver table with cleaned data...")

        spark_df = spark.createDataFrame(pandas_df)

        spark_df.write.format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .saveAsTable(full_table_name)

        print(f"Replaced Silver table: {full_table_name}")

    else:
        print(f"Table does not exist: {full_table_name}")
        print("Creating new Silver Delta table...")

        spark_df = spark.createDataFrame(pandas_df)

        spark_df.write.format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .saveAsTable(full_table_name)

        print(f"Created Silver table: {full_table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
