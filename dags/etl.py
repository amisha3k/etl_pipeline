from airflow import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import  PostgresHook
from datetime import datetime, timedelta
#from airflow.utils.dates import days_ago
import json

#defining the dag
with DAG(
    dag_id='nasa_apos_postgres',
    start_date=datetime(2025, 1, 1),
    schedule='@daily',
    catchup=False
) as dag:
    
    #step 1 : create the table if it exists
    @task
    def create_table():
        postgres_hook=PostgresHook(postgres_conn_id="my_postgres_connection")

        create_table_query="""                                                   
        CREATE TABLE IF NOT EXISTS apod_data(
             id serial primary key,
             title varchar(255),
             explanation text,
             url text,
             date date,
             media_type varchar(50)
        )
        """
        postgres_hook.run(create_table_query)

    #step 2 : extract the NASA API data(APOD) - Astonomy picture of the day[extract pipeline part]
    #https://api.nasa.gov/planetary/apod?api_key=gHnNEhCLubR6cF64ab1CrpyX4g0rOswLoFdD50AM
    extract_apod=HttpOperator(
        task_id='extract_apod',
        http_conn_id='nasa_api',  #connection id defined in airflow for nasa api
        endpoint='planetary/apod', #nasa api endpoint for apod
        method='GET',
        data={"api_key":"{{conn.nasa_api.extra_dejson.api_key}}"} ,
        response_filter=lambda response:response.json(), #convert response to json
        #log_response=True
    )

    #step 3 : Transform the data (i will pick information that i need to save)
    @task
    def transfor_apod_data(response):
        apod_data={
            'title':response.get('title',''),
            'explanation':response.get('explanation',''),
            'url':response.get('url',''),
            'date':response.get('date',''),
            'media_type':response.get('media_type','')
        }
        return apod_data

    #step 4: Load the data into Postgres SQL
    @task
    def load_data_tp_postgres(apod_data):
        postgres_hook=PostgresHook(postgres_conn_id='my_postgres_connection')
        
        #sql insert query
        insert_query="""
        INSERT INTO apod_data(title,explanation,url,date,media_type)
        VALUES(%s,%s,%s,%s,%s);
        """
        #execute the sql query
        postgres_hook.run(insert_query,parameters=(
            apod_data['title'],
            apod_data['explanation'],
            apod_data['url'],
            apod_data['date'],
            apod_data['media_type']
        ))

    #step 5 : verify the data DBviewer  
      

    #step 6 : defining task dependencies
    #Extract
    create_table() >> extract_apod #ensure table is created before extraction
    api_response=extract_apod.output
    #Transform
    transfor_data=transfor_apod_data(api_response)
    #Load
    load_data_tp_postgres(transfor_data)
