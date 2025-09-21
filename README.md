Project Description and Architecture

The project involves creating an ETL (Extract, Transform, Load) pipeline using Apache Airflow. The pipeline extracts data from an external API, specifically the NASA Astronomy Picture of the Day API, which is openly available. The data is then transformed and loaded into a PostgreSQL database. The entire workflow is orchestrated by Airflow, which allows scheduling, monitoring, and managing workflows. Docker is used to run both Airflow and PostgreSQL as services, ensuring an isolated and reproducible environment.

Airflow and PostgreSQL will both run as containers in Docker. Airflow hooks will be utilized to handle the ETL process, particularly for pushing data to PostgreSQL.

Key Components of the Project

Airflow: Used for orchestration and workflow management.
DAGs: Airflow Directed Acyclic Graphs will be defined for the ETL process.
API Source: The NASA Astronomy Picture of the Day API serves as the data source.
Transformation: Data will be processed and formatted as needed.
PostgreSQL Database: The final destination for the transformed data.
Docker: Ensures services run in isolated containers.

Project Tasks and Features
Three main tasks will be implemented:

HTTP Operator: Used to make an HTTP GET request to the NASA APOD API. The response is in JSON format and contains fields such as the title, explanation, and URL of the picture.

Transformation: The extracted JSON data is processed in the transform task using Airflow's task decorator. Relevant fields like title, explanation, URL, and date are extracted and formatted for the database.

Load: The transformed data is loaded into the PostgreSQL table using the Postgres hook. Different hooks are available in Airflow, such as the S3 hook for cloud storage.
