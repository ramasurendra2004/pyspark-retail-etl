# 🛒 Retail ETL Pipeline using PySpark

## 📌 Project Overview

This project is a modular ETL (Extract, Transform, Load) pipeline built using **PySpark** on the Brazilian **Olist E-commerce Dataset**.

The pipeline extracts data from multiple CSV files, performs business transformations and analytical reporting using PySpark DataFrames, and is designed to save the processed reports in Parquet or CSV format.

The project demonstrates real-world Data Engineering concepts including joins, aggregations, window functions, reusable ETL modules, and business reporting.
---
## Dataset

This project uses the Brazilian Olist E-commerce Dataset.

Download the dataset and place the CSV files inside:

```
data/raw/
```

Required files:

- olist_orders_dataset.csv
- olist_customers_dataset.csv
- olist_order_items_dataset.csv
- olist_products_dataset.csv
- olist_order_payments_dataset.csv
- olist_order_reviews_dataset.csv
- olist_sellers_dataset.csv
- olist_geolocation_dataset.csv
- product_category_name_translation.csv
---
---

# 🚀 Technologies Used

- Python 3.x
- PySpark
- Apache Spark
- Git & GitHub
- VS Code

---

# 📂 Dataset

Brazilian Olist E-Commerce Dataset

Datasets used:

- olist_orders_dataset.csv
- olist_customers_dataset.csv
- olist_order_items_dataset.csv
- olist_products_dataset.csv
- olist_order_payments_dataset.csv
- olist_order_reviews_dataset.csv
- olist_sellers_dataset.csv
- olist_geolocation_dataset.csv

---

# 📁 Project Structure

```
Retail_ETL_Project/
│
├── data/
│   ├── raw/
│   └── output/
│
├── src/
│   ├── extract.py
│   ├── explore.py
│   ├── transform.py
│   ├── load.py
│   └── main.py
│
├── requirements.txt
├── README.md
└── .gitignore
```

---

# ⚙️ ETL Workflow

```
Extract
   │
   ▼
Explore
   │
   ▼
Transform
   │
   ▼
Generate Business Reports
   │
   ▼
Load (Parquet / CSV)
```

---

# 📊 Business Reports

The project generates multiple business reports including:

### Order Analytics

- Monthly Orders Report
- Monthly Order Trend
- Previous Month Order Comparison
- Running Total Orders
- Order Status Distribution

### Customer Analytics

- State-wise Orders
- Top 10 Cities by Delivered Orders
- Top 10 Customers
- Top 5 Customers by Delivery Time
- Top 3 Customers in Each State
- Customer Retention Analysis
- Next Purchase Analysis

### Revenue Analytics

- Monthly Revenue Report
- State-wise Revenue

### Payment Analytics

- Payment Method Distribution

### Product Analytics

- Top Selling Products
- Product Category Sales

### Seller Analytics

- Top Sellers

### Review Analytics

- Review Score Distribution
- Average Review Score

---

# 🔥 PySpark Concepts Demonstrated

- DataFrame API
- Joins
- GroupBy Aggregations
- Window Functions
- Rank
- Dense Rank
- Lag
- Lead
- Running Total
- Date Transformations
- Modular ETL Design
- Reusable Functions

---

# 📈 Output

Reports can be written in:

- Parquet
- CSV

Output directory:

```
data/output/
```

---

# ▶️ How to Run

Clone the repository

```bash
git clone <repository-url>
```

Create virtual environment

```bash
python -m venv myenv
```

Activate virtual environment

Windows

```bash
myenv\Scripts\activate
```

Install dependencies

```bash
pip install -r requirements.txt
```

Run

```bash
python src/main.py
```

---

# ⚠️ Note

When running on Windows using PySpark installed via pip, writing Parquet files may require Hadoop (`winutils.exe`) and the `HADOOP_HOME` environment variable. If this is not configured, comment out the `save_dataframe()` calls while running the project.

---

# 🎯 Skills Demonstrated

- ETL Pipeline Development
- Data Cleaning
- Data Transformation
- Business Reporting
- Spark SQL Functions
- Window Functions
- Data Engineering Best Practices
- Modular Project Design
- Git Version Control

---

# 👨‍💻 Author

**Ram Surendra Sai**

Aspiring Data Engineer

GitHub: https://github.com/<your-github-username>

LinkedIn: https://linkedin.com/in/<BATNA RAMA SURENDRA SAI>
