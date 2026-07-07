from pyspark.sql.functions import (
    year,
    month,
    datediff,
    count,
    avg,
    sum,
    max,
    min,
    desc,
    rank,
    dense_rank,
    row_number,
    lag,
    lead,
    col
)

from pyspark.sql.window import Window


# ==========================================================
# BASIC TRANSFORMATIONS
# ==========================================================

def join_orders_customers(orders_df, customers_df):
    return (
        orders_df
        .join(customers_df, on="customer_id", how="inner")
    )


def filter_delivered_orders(orders_df):
    return (
        orders_df
        .filter(col("order_status") == "delivered")
    )


def add_purchase_year(orders_df):
    return (
        orders_df.withColumn(
            "purchase_year",
            year("order_purchase_timestamp")
        )
    )


def add_purchase_month(orders_df):
    return (
        orders_df.withColumn(
            "purchase_month",
            month("order_purchase_timestamp")
        )
    )


def calculate_delivery_days(orders_df):
    return (
        orders_df.withColumn(
            "delivery_days",
            datediff(
                col("order_delivered_customer_date"),
                col("order_purchase_timestamp")
            )
        )
    )


# ==========================================================
# EXPLORATION HELPERS
# ==========================================================

def find_duplicate_values(df, column_name):
    return (
        df.groupBy(column_name)
        .count()
        .filter(col("count") > 1)
    )


# ==========================================================
# ORDER REPORTS
# ==========================================================

def monthly_orders_report(orders_df):

    return (
        orders_df
        .groupBy(
            "purchase_year",
            "purchase_month"
        )
        .agg(
            count("*").alias("total_orders"),
            avg("delivery_days").alias("avg_delivery_days")
        )
        .orderBy(
            "purchase_year",
            "purchase_month"
        )
    )


def order_status_distribution(orders_df):

    return (
        orders_df
        .groupBy("order_status")
        .agg(
            count("*").alias("total_orders")
        )
        .orderBy(
            desc("total_orders")
        )
    )


def monthly_orders_with_previous_month(orders_df):

    window_spec = Window.orderBy(
        "purchase_year",
        "purchase_month"
    )

    return (
        orders_df
        .groupBy(
            "purchase_year",
            "purchase_month"
        )
        .agg(
            count("*").alias("total_orders")
        )
        .withColumn(
            "previous_month_orders",
            lag("total_orders").over(window_spec)
        )
        .withColumn(
            "growth",
            col("total_orders") -
            col("previous_month_orders")
        )
        .orderBy(
            "purchase_year",
            "purchase_month"
        )
    )


def cumulative_monthly_orders(orders_df):

    window_spec = (
        Window
        .orderBy(
            "purchase_year",
            "purchase_month"
        )
    )

    return (
        orders_df
        .groupBy(
            "purchase_year",
            "purchase_month"
        )
        .agg(
            count("*").alias("total_orders")
        )
        .withColumn(
            "running_total",
            sum("total_orders").over(window_spec)
        )
    )


# ==========================================================
# CUSTOMER REPORTS
# ==========================================================

def state_wise_orders_report(
    orders_df,
    customers_df
):

    return (
        orders_df
        .join(
            customers_df,
            on="customer_id",
            how="inner"
        )
        .groupBy("customer_state")
        .agg(
            count("*").alias("total_orders")
        )
        .orderBy(
            desc("total_orders")
        )
    )


def top_10_cities_with_delivered_orders(
    orders_df,
    customers_df
):

    return (
        orders_df
        .join(
            customers_df,
            on="customer_id",
            how="inner"
        )
        .filter(
            col("order_status") == "delivered"
        )
        .groupBy("customer_city")
        .agg(
            count("*").alias("total_orders")
        )
        .orderBy(
            desc("total_orders")
        )
        .limit(10)
    )


def top_5_states_on_avg_delivery_days(
    orders_df,
    customers_df
):

    return (
        orders_df
        .join(
            customers_df,
            on="customer_id",
            how="inner"
        )
        .filter(
            col("order_status") == "delivered"
        )
        .groupBy("customer_state")
        .agg(
            avg("delivery_days")
            .alias("avg_delivery_days")
        )
        .orderBy(
            desc("avg_delivery_days")
        )
        .limit(5)
    )


def top_10_customers_with_most_orders(
    orders_df,
    customers_df
):

    return (
        orders_df
        .join(
            customers_df,
            on="customer_id",
            how="inner"
        )
        .groupBy("customer_unique_id")
        .agg(
            count("*").alias("total_orders")
        )
        .orderBy(
            desc("total_orders")
        )
        .limit(10)
    )


def top_5_customers_on_avg_delivery_days(
    orders_df,
    customers_df
):

    return (
        orders_df
        .join(
            customers_df,
            on="customer_id",
            how="inner"
        )
        .filter(
            col("order_status") == "delivered"
        )
        .groupBy("customer_unique_id")
        .agg(
            avg("delivery_days")
            .alias("avg_delivery_days")
        )
        .orderBy(
            desc("avg_delivery_days")
        )
        .limit(5)
    )
# ==========================================================
# CUSTOMER RANKING REPORTS
# ==========================================================

def top_5_customers_on_no_of_orders(
    orders_df,
    customers_df
):

    window_spec = Window.orderBy(
        desc("total_orders")
    )

    return (
        orders_df
        .join(
            customers_df,
            on="customer_id",
            how="inner"
        )
        .groupBy("customer_unique_id")
        .agg(
            count("*").alias("total_orders")
        )
        .withColumn(
            "rank",
            rank().over(window_spec)
        )
        .orderBy("rank")
        .limit(5)
    )


def top_3_customers_based_on_state(
    orders_df,
    customers_df
):

    window_spec = (
        Window
        .partitionBy("customer_state")
        .orderBy(desc("total_orders"))
    )

    return (
        orders_df
        .join(
            customers_df,
            on="customer_id",
            how="inner"
        )
        .groupBy(
            "customer_state",
            "customer_unique_id"
        )
        .agg(
            count("*").alias("total_orders")
        )
        .withColumn(
            "rank",
            rank().over(window_spec)
        )
        .filter(col("rank") <= 3)
        .orderBy(
            "customer_state",
            "rank"
        )
    )


# ==========================================================
# CUSTOMER RETENTION
# ==========================================================

def customer_retention_report(
    orders_df,
    customers_df
):

    window_spec = (
        Window
        .partitionBy("customer_unique_id")
        .orderBy("order_purchase_timestamp")
    )

    return (
        orders_df
        .join(
            customers_df,
            on="customer_id",
            how="inner"
        )
        .withColumn(
            "previous_order",
            lag("order_purchase_timestamp").over(window_spec)
        )
        .withColumn(
            "days_since_previous",
            datediff(
                col("order_purchase_timestamp"),
                col("previous_order")
            )
        )
    )


def customer_next_purchase_report(
    orders_df,
    customers_df
):

    window_spec = (
        Window
        .partitionBy("customer_unique_id")
        .orderBy("order_purchase_timestamp")
    )

    return (
        orders_df
        .join(
            customers_df,
            on="customer_id",
            how="inner"
        )
        .withColumn(
            "next_order",
            lead("order_purchase_timestamp").over(window_spec)
        )
        .withColumn(
            "days_until_next_order",
            datediff(
                col("next_order"),
                col("order_purchase_timestamp")
            )
        )
    )


# ==========================================================
# REVENUE REPORTS
# ==========================================================

def state_wise_revenue(
    orders_df,
    customers_df,
    order_payments_df
):

    return (
        orders_df
        .join(
            customers_df,
            on="customer_id",
            how="inner"
        )
        .join(
            order_payments_df,
            on="order_id",
            how="inner"
        )
        .groupBy("customer_state")
        .agg(
            sum("payment_value")
            .alias("total_revenue")
        )
        .orderBy(
            desc("total_revenue")
        )
    )


def monthly_revenue_report(
    orders_df,
    order_payments_df
):

    return (
        orders_df
        .join(
            order_payments_df,
            on="order_id",
            how="inner"
        )
        .groupBy(
            "purchase_year",
            "purchase_month"
        )
        .agg(
            sum("payment_value")
            .alias("monthly_revenue")
        )
        .orderBy(
            "purchase_year",
            "purchase_month"
        )
    )


# ==========================================================
# PAYMENT REPORTS
# ==========================================================

def payment_type_distribution(
    order_payments_df
):

    return (
        order_payments_df
        .groupBy("payment_type")
        .agg(
            count("*").alias("total_transactions"),
            sum("payment_value").alias("total_payment")
        )
        .orderBy(
            desc("total_transactions")
        )
    )


# ==========================================================
# PRODUCT REPORTS
# ==========================================================

def top_selling_products(
    order_items_df
):

    return (
        order_items_df
        .groupBy("product_id")
        .agg(
            count("*").alias("total_orders"),
            sum("price").alias("total_sales")
        )
        .orderBy(
            desc("total_orders")
        )
        .limit(10)
    )


def top_product_categories(
    order_items_df,
    products_df
):

    return (
        order_items_df
        .join(
            products_df,
            on="product_id",
            how="inner"
        )
        .groupBy(
            "product_category_name"
        )
        .agg(
            count("*").alias("total_orders"),
            sum("price").alias("total_sales")
        )
        .orderBy(
            desc("total_sales")
        )
    )


# ==========================================================
# SELLER REPORTS
# ==========================================================

def top_sellers(
    order_items_df
):

    return (
        order_items_df
        .groupBy("seller_id")
        .agg(
            count("*").alias("total_orders"),
            sum("price").alias("total_sales")
        )
        .orderBy(
            desc("total_sales")
        )
        .limit(10)
    )


# ==========================================================
# REVIEW REPORTS
# ==========================================================

def review_score_distribution(
    order_reviews_df
):

    return (
        order_reviews_df
        .groupBy("review_score")
        .agg(
            count("*").alias("total_reviews")
        )
        .orderBy("review_score")
    )


def average_review_score(
    order_reviews_df
):

    return (
        order_reviews_df
        .agg(
            avg("review_score")
            .alias("average_review_score")
        )
    )