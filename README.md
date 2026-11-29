# 🛒 Amazon Sales Data Engineering Project Using PySpark

## 📌 Project Overview

This project focuses on analyzing Amazon product and customer review data using **Apache PySpark**. It uses PySpark DataFrames and Spark SQL to explore product ratings, customer engagement, product discounts, and other useful insights from an Amazon dataset.

The project demonstrates how big data processing techniques can be used to analyze e-commerce data efficiently.

## 🎯 Project Objectives

- Load and process Amazon product data using PySpark.
- Explore product information and dataset structure.
- Identify the top 10 products based on average ratings.
- Find the most-reviewed products.
- Analyze average discount percentages across product categories.
- Understand user engagement through product ratings.
- Perform data analysis using Spark SQL.

## 🛠️ Technologies Used

- **Python**
- **Apache PySpark**
- **Jupyter Notebook**
- **JupyterLab**
- **Pandas / CSV dataset**

## 📂 Repository Structure

```text
Amazon-PySpark-Project/
│
├── Amazon Pyspark Project.ipynb
├── amazon.csv
├── requirements.txt
└── README.md
```

## 📊 Dataset Description

The project uses an Amazon product dataset (`amazon.csv`) containing product details, pricing information, ratings, and customer reviews.

### Dataset Features

| Column | Description |
|---|---|
| product_id | Unique product identifier |
| product_name | Name of the product |
| category | Product category |
| discounted_price | Discounted product price |
| actual_price | Original product price |
| discount_percentage | Discount percentage |
| rating | Product rating |
| rating_count | Number of ratings |
| about_product | Product description |
| user_id | Customer identifier |
| user_name | Customer name |
| review_id | Review identifier |
| review_title | Review title |
| review_content | Review content |
| img_link | Product image URL |
| product_link | Amazon product URL |

## ⚙️ Project Workflow

### 1. Import Required Libraries

Import the necessary PySpark libraries and functions, including:

- SparkSession
- expr
- avg
- count
- desc
- length
- when
- col

### 2. Create Spark Session

Initialize a Spark session for processing Amazon sales data.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Amazon Sales Project") \
    .getOrCreate()
```

### 3. Load the Dataset

Read the Amazon CSV dataset into a PySpark DataFrame.

```python
df1 = spark.read.format("csv") \
    .option("header", "true") \
    .load("amazon.csv")
```

### 4. Explore the Dataset

Display the dataset and inspect its schema.

```python
df1.show()
df1.printSchema()
```

Select product names:

```python
df1.select("product_name").show()
```

### 5. Top 10 Products by Rating

Calculate the average rating for each product and identify the top 10 products.

```python
top_rated_product = (
    df1.withColumn(
        "rating",
        expr("try_cast(rating AS DOUBLE)")
    )
    .groupBy("product_id", "product_name")
    .agg(avg("rating").alias("avg_rating"))
    .orderBy(desc("avg_rating"))
    .limit(10)
)

top_rated_product.show()
```

### 6. Most Reviewed Products

Identify the 10 products with the highest number of dataset records.

```python
most_reviewed_product = (
    df1.groupBy("product_id", "product_name")
    .count()
    .orderBy(desc("count"))
    .limit(10)
)

most_reviewed_product.show()
```

### 7. Discount Analysis

Calculate the average discount percentage for each product category.

```python
discount_analysis = (
    df1.withColumn(
        "discount_percentage",
        expr("try_cast(discount_percentage AS DOUBLE)")
    )
    .groupBy("category")
    .agg(avg("discount_percentage").alias("avg_discount"))
)

discount_analysis.show()
```

### 8. User Engagement Analysis

Analyze average product ratings and rating counts for each product.

```python
user_engagement = (
    df1.withColumn(
        "rating",
        expr("try_cast(rating AS DOUBLE)")
    )
    .groupBy("product_id")
    .agg(
        avg("rating").alias("avg_rating"),
        count("rating").alias("rating_count")
    )
)

user_engagement.show()
```

### 9. Spark SQL Analysis

Create a temporary SQL view from the DataFrame.

```python
df1.createOrReplaceTempView("amazon_sales_table")
```

Count the total number of records:

```python
result = spark.sql(
    "SELECT COUNT(*) FROM amazon_sales_table"
)

result.show()
```

Retrieve the first 10 records ordered by product ID in descending order:

```python
top10_product = spark.sql(
    "SELECT * FROM amazon_sales_table ORDER BY product_id DESC LIMIT 10"
)

top10_product.show()
```

## 🚀 Installation and Setup

### Prerequisites

Make sure you have installed:

- Python 3
- Jupyter Notebook or JupyterLab
- Java runtime compatible with your installed PySpark version

### Step 1: Clone the Repository

```bash
git clone https://github.com/YOUR-USERNAME/Amazon-PySpark-Project.git
```

### Step 2: Navigate to the Project Directory

```bash
cd Amazon-PySpark-Project
```

### Step 3: Install Dependencies

```bash
pip install -r requirements.txt
```

### Step 4: Launch Jupyter Notebook

```bash
jupyter notebook
```

Alternatively:

```bash
jupyter lab
```

### Step 5: Run the Project

1. Open `Amazon Pyspark Project.ipynb`.
2. Make sure `amazon.csv` is in the same directory.
3. Run the notebook cells sequentially.
4. Explore the results generated by PySpark.

## 📦 Requirements

The project dependencies are listed in `requirements.txt`:

```text
notebook
jupyterlab
pyspark
```

## 💡 Key Learnings

Through this project, I explored:

- Working with Apache PySpark.
- Loading and processing CSV datasets.
- Creating and manipulating Spark DataFrames.
- Applying aggregation functions such as `avg()` and `count()`.
- Performing grouping and sorting operations.
- Handling numeric data conversion using `try_cast()`.
- Creating temporary SQL views.
- Executing SQL queries using Spark SQL.
- Analyzing e-commerce product and customer review data.

## 🔮 Future Improvements

- Perform more detailed customer review analysis.
- Analyze product pricing and discount trends.
- Add data visualization using Matplotlib or Seaborn.
- Perform sentiment analysis on customer reviews.
- Build an interactive Amazon sales analytics dashboard.
- Optimize data processing and transformation workflows.

## 👨‍💻 Author

**Rudrashis Chowdhury**

---

⭐ If you find this project useful, consider giving the repository a star!