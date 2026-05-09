%md
"""
=========================================
Medium Authors Data Analysis
=========================================

Note: This code was originally developed in an Apache Zeppelin notebook (.zpln). 
It has been exported as a standard Python script for easier viewing on GitHub.
"""

### Data Task
Find the name of the author that has the most posts. Also find their email.

%pyspark
#Read online csv
import string
from pyspark.sql import DataFrame
from pyspark.sql.functions import current_timestamp
from pyspark import SparkFiles

#Defining the url
url_authors = "https://gist.githubusercontent.com/ngoet/1b0e8b14a4169e42d9192a9b18e73afa/raw/6edd8d67c985fe6af575726ebc12a6c6bfcfbee7/medium_authors_table.csv"
#Adding the file
spark.sparkContext.addFile(url_authors)
#Getting the local file path
filePath_medium_authors  = 'file://' +SparkFiles.get('medium_authors_table.csv')
#Reading the csv into a Dataframe
authorsDf = spark.read.csv(filePath_medium_authors, header=True, inferSchema=True)
#Printing the schema to see the exact column names and data types of the authorsDf Dataframe
authorsDf.printSchema()
#Showing the first 5 rows
authorsDf.limit(5).show()

#Registering the DataFrame as a SQL temporary view if wanted to work with pure SQL and not Pyspark from here [cite: 2]
authorsDf.createOrReplaceTempView("authorsDf")

%pyspark
#Read online csv
import string
from pyspark.sql import DataFrame
from pyspark.sql.functions import current_timestamp
from pyspark import SparkFiles

#Defining the url
url_posts = "https://gist.githubusercontent.com/ngoet/1b0e8b14a4169e42d9192a9b18e73afa/raw/6edd8d67c985fe6af575726ebc12a6c6bfcfbee7/medium_posts_table.csv"
#Adding the file
spark.sparkContext.addFile(url_posts)
#Getting the local file path
filePath_medium_posts  = 'file://' +SparkFiles.get('medium_posts_table.csv')
#Reading the csv into a Dataframe
postsDf = spark.read.csv(filePath_medium_posts, header=True, inferSchema=True)
#Printing the schema to see the exact column names and data types of the postsDf Dataframe
postsDf.printSchema()
#Showing the first 5 rows
postsDf.limit(5).show()

#Registering the DataFrame as a SQL temporary view if wanted to work with pure SQL and not Pyspark from here
postsDf.createOrReplaceTempView("postsDf")

%pyspark
Df_joined=authorsDf.join(postsDf,on="author_id",how="left")
#Printing the schema to see the exact column names and data types of the postsDf Dataframe
Df_joined.printSchema()
#Showing the first 5 rows
Df_joined.limit(5).show()

#RegisterING the joined DataFrame as a SQL temporary view
Df_joined.createOrReplaceTempView("joined_table")
#Running relevant SQL query
result=spark.sql("""
SELECT 
concat(author_first_name,' ',author_last_name) as full_author_name,
email,
COUNT(post_id) AS posts_count_per_author
FROM joined_table
GROUP BY full_author_name, email
ORDER BY posts_count_per_author DESC
LIMIT 1 
""")
result.show()

