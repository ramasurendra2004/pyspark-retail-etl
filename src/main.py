from pyspark.sql import SparkSession

from extract import extract_csv

from explore import (
    explore_dataframe,
    count_null_values,
    count_duplicate_values
)

from transform import (
    join_orders_customers,
    filter_delivered_orders,
    add_purchase_year,
    add_purchase_month,
    calculate_delivery_days,

    monthly_orders_report,
    monthly_orders_with_previous_month,
    cumulative_monthly_orders,
    order_status_distribution,

    state_wise_orders_report,
    top_10_cities_with_delivered_orders,
    top_5_states_on_avg_delivery_days,

    top_10_customers_with_most_orders,
    top_5_customers_on_avg_delivery_days,
    top_5_customers_on_no_of_orders,
    top_3_customers_based_on_state,
    customer_retention_report,
    customer_next_purchase_report,

    state_wise_revenue,
    monthly_revenue_report,

    payment_type_distribution,

    top_selling_products,
    top_product_categories,

    top_sellers,

    review_score_distribution,
    average_review_score
)

from load import save_dataframe


# ======================================================
# Spark Session
# ======================================================

spark = (
    SparkSession
    .builder
    .appName("Retail ETL Project")
    .getOrCreate()
)

# ======================================================
# Extract
# ======================================================

orders_df = extract_csv(
    spark,
    r"data\raw\olist_orders_dataset.csv"
)

customers_df = extract_csv(
    spark,
    r"data\raw\olist_customers_dataset.csv"
)

order_items_df = extract_csv(
    spark,
    r"data\raw\olist_order_items_dataset.csv"
)

products_df = extract_csv(
    spark,
    r"data\raw\olist_products_dataset.csv"
)

sellers_df = extract_csv(
    spark,
    r"data\raw\olist_sellers_dataset.csv"
)

order_reviews_df = extract_csv(
    spark,
    r"data\raw\olist_order_reviews_dataset.csv"
)

order_payments_df = extract_csv(
    spark,
    r"data\raw\olist_order_payments_dataset.csv"
)

geolocation_df = extract_csv(
    spark,
    r"data\raw\olist_geolocation_dataset.csv"
)

# ======================================================
# Explore
# ======================================================

explore_dataframe(orders_df, "Orders")
explore_dataframe(customers_df, "Customers")
explore_dataframe(order_items_df, "Order Items")
explore_dataframe(products_df, "Products")
explore_dataframe(sellers_df, "Sellers")
explore_dataframe(order_reviews_df, "Reviews")
explore_dataframe(order_payments_df, "Payments")
explore_dataframe(geolocation_df, "Geolocation")


print("Null Delivery Dates :",
      count_null_values(
          orders_df,
          "order_delivered_customer_date"
      ))

print(
    "Duplicate Customer IDs :",
    count_duplicate_values(
        customers_df,
        "customer_id"
    )
)

# ======================================================
# Transform
# ======================================================

orders_df = add_purchase_year(orders_df)

orders_df = add_purchase_month(orders_df)

orders_df = calculate_delivery_days(orders_df)

delivered_orders_df = filter_delivered_orders(
    orders_df
)

orders_customers_df = join_orders_customers(
    orders_df,
    customers_df
)

print("Orders + Customers")
orders_customers_df.show(5)
# ======================================================
# BUSINESS REPORTS
# ======================================================

monthly_orders_df = monthly_orders_report(orders_df)

previous_month_orders_df = (
    monthly_orders_with_previous_month(orders_df)
)

running_total_orders_df = (
    cumulative_monthly_orders(orders_df)
)

order_status_df = (
    order_status_distribution(orders_df)
)

state_wise_orders_df = (
    state_wise_orders_report(
        orders_df,
        customers_df
    )
)

top_cities_df = (
    top_10_cities_with_delivered_orders(
        orders_df,
        customers_df
    )
)

top_states_delivery_df = (
    top_5_states_on_avg_delivery_days(
        orders_df,
        customers_df
    )
)

top_customers_df = (
    top_10_customers_with_most_orders(
        orders_df,
        customers_df
    )
)

top_customers_rank_df = (
    top_5_customers_on_no_of_orders(
        orders_df,
        customers_df
    )
)

top_customers_state_df = (
    top_3_customers_based_on_state(
        orders_df,
        customers_df
    )
)

customer_retention_df = (
    customer_retention_report(
        orders_df,
        customers_df
    )
)

customer_next_purchase_df = (
    customer_next_purchase_report(
        orders_df,
        customers_df
    )
)

state_revenue_df = (
    state_wise_revenue(
        orders_df,
        customers_df,
        order_payments_df
    )
)

monthly_revenue_df = (
    monthly_revenue_report(
        orders_df,
        order_payments_df
    )
)

payment_distribution_df = (
    payment_type_distribution(
        order_payments_df
    )
)

top_products_df = (
    top_selling_products(
        order_items_df
    )
)

top_categories_df = (
    top_product_categories(
        order_items_df,
        products_df
    )
)

top_sellers_df = (
    top_sellers(
        order_items_df
    )
)

review_distribution_df = (
    review_score_distribution(
        order_reviews_df
    )
)

average_review_df = (
    average_review_score(
        order_reviews_df
    )
)


# ======================================================
# SHOW REPORTS
# ======================================================

print("\n========== MONTHLY ORDERS ==========")
monthly_orders_df.show()

print("\n========== ORDER STATUS ==========")
order_status_df.show()

print("\n========== STATE ORDERS ==========")
state_wise_orders_df.show()

print("\n========== TOP CITIES ==========")
top_cities_df.show()

print("\n========== TOP CUSTOMERS ==========")
top_customers_df.show()

print("\n========== STATE REVENUE ==========")
state_revenue_df.show()

print("\n========== MONTHLY REVENUE ==========")
monthly_revenue_df.show()

print("\n========== PAYMENT DISTRIBUTION ==========")
payment_distribution_df.show()

print("\n========== TOP PRODUCTS ==========")
top_products_df.show()

print("\n========== TOP SELLERS ==========")
top_sellers_df.show()

print("\n========== REVIEW DISTRIBUTION ==========")
review_distribution_df.show()


# ======================================================
# LOAD REPORTS
# ======================================================

'''save_dataframe(
    monthly_orders_df,
    r"data\output\monthly_orders",
    file_format="csv"
)

save_dataframe(
    state_wise_orders_df,
    r"data\output\state_wise_orders",
    file_format="csv"
)

save_dataframe(
    state_revenue_df,
    r"data\output\state_wise_revenue",
    file_format="csv"
)

save_dataframe(
    monthly_revenue_df,
    r"data\output\monthly_revenue",
    file_format="csv"
)

save_dataframe(
    payment_distribution_df,
    r"data\output\payment_distribution",
    file_format="csv"
)

save_dataframe(
    top_products_df,
    r"data\output\top_products",
    file_format="csv"
)

save_dataframe(
    top_categories_df,
    r"data\output\top_categories",
    file_format="csv"
)

save_dataframe(
    top_sellers_df,
    r"data\output\top_sellers",
    file_format="csv"
)

save_dataframe(
    review_distribution_df,
    r"data\output\review_distribution",
    file_format="csv"
)

save_dataframe(
    customer_retention_df,
    r"data\output\customer_retention",
    file_format="csv"
)

save_dataframe(
    customer_next_purchase_df,
    r"data\output\customer_next_purchase",
    file_format="csv"
)'''


# ======================================================
# STOP SPARK
# ======================================================

spark.stop()