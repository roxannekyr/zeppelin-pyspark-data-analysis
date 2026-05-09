# Medium Authors Data Analysis — PySpark & Apache Zeppelin

![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Apache Zeppelin](https://img.shields.io/badge/Apache%20Zeppelin-1A73E8?style=for-the-badge&logo=apache&logoColor=white)
![SQL](https://img.shields.io/badge/Spark%20SQL-CC2927?style=for-the-badge&logo=databricks&logoColor=white)

> **Goal:** Identify the most prolific author on Medium — by name and email — using distributed data processing with PySpark on Apache Zeppelin.

---

##  Problem Statement

Given two relational datasets from a simulated Medium platform:

- **Authors Table** — author IDs, first/last names, and emails
- **Posts Table** — post IDs, author IDs, and article titles

**Find:** The author with the highest number of published posts, along with their contact email.

---

## Architecture & Workflow

```
Raw CSV (GitHub Gist)
        │
        ▼
 SparkContext.addFile()         ← Distributed file loading
        │
        ▼
 spark.read.csv()               ← Schema inference + DataFrame creation
        │
        ▼
 DataFrame JOIN (author_id)     ← Left join: Authors ⟕ Posts
        │
        ▼
 createOrReplaceTempView()      ← Register as SQL virtual table
        │
        ▼
 Spark SQL: GROUP BY + COUNT    ← Aggregate post counts per author
        │
        ▼
 ORDER BY DESC + LIMIT 1        ← Identify top author
```

---

## Technical Stack

| Layer | Technology |
|---|---|
| Processing Engine | Apache Spark (PySpark) |
| Notebook Environment | Apache Zeppelin |
| Query Language | Spark SQL |
| Data Format | CSV (remote ingestion via HTTP) |
| Schema Handling | Automatic inference (`inferSchema=True`) |

---

## Data Sources

Both datasets are sourced remotely at runtime — no local files required.

| Dataset | Fields |
|---|---|
| `medium_authors_table.csv` | `author_id`, `author_first_name`, `author_last_name`, `email` |
| `medium_posts_table.csv` | `post_id`, `author_id`, `article_title` |

> Source: [GitHub Gist by @ngoet](https://gist.githubusercontent.com/ngoet/1b0e8b14a4169e42d9192a9b18e73afa)

---

## Key Implementation Highlights

### 1. Remote Data Ingestion with SparkFiles
```python
spark.sparkContext.addFile(url_authors)
filePath = 'file://' + SparkFiles.get('medium_authors_table.csv')
authorsDf = spark.read.csv(filePath, header=True, inferSchema=True)
```
> Using `SparkFiles` ensures the CSV is distributed across all worker nodes — a production-grade pattern for cluster environments.

### 2. DataFrame Join
```python
Df_joined = authorsDf.join(postsDf, on="author_id", how="left")
```
> A **left join** preserves all authors, including those with zero posts — important for complete aggregation.

### 3. SQL Aggregation via Temporary View
```python
Df_joined.createOrReplaceTempView("joined_table")

result = spark.sql("""
    SELECT 
        concat(author_first_name, ' ', author_last_name) AS full_author_name,
        email,
        COUNT(post_id) AS posts_count_per_author
    FROM joined_table
    GROUP BY full_author_name, email
    ORDER BY posts_count_per_author DESC
    LIMIT 1
""")
result.show()
```
> Registering DataFrames as SQL views allows seamless switching between the PySpark API and standard SQL — a flexible pattern for mixed teams.

## Skills Demonstrated

- **Distributed Data Processing** — Loading and transforming data with the PySpark DataFrame API
- **Multi-source Data Integration** — Joining datasets on a shared key (`author_id`)
- **SQL on Spark** — Leveraging `createOrReplaceTempView` for ad-hoc analytical SQL
- **Schema Exploration** — Using `printSchema()` and `.show()` for data validation
- **Remote Data Ingestion** — Cluster-safe file loading via `SparkFiles`
- **Aggregation & Ranking** — `GROUP BY`, `COUNT`, `ORDER BY`, `LIMIT` patterns for top-N analysis



---

*Built as part of a Big Data Engineering exercise using Apache Spark and Zeppelin.*
