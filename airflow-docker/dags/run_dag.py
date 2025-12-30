from airflow.decorators import dag,task
import polars as pl
import requests
import json
import psycopg2
from psycopg2.extras import execute_values
import os
default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': 5}

@dag(
    dag_id='fpl_data_processing',
    default_args=default_args,
    schedule='@daily',
    start_date=None,
    catchup=False,
    tags=['fpl','data','processing'],
)
def fpl_data_processing_dag():
    @task()
    def extract():
        url = "https://fantasy.premierleague.com/api/bootstrap-static/"
        response = requests.get(url)
        data = response.json()
        return data
    @task()
    def only_get_relevant_data(data:json)->json:
        players_info=data['elements']
        teams_info=data['teams']
        positions_info=data['element_types']
        dict_data={'players_info':players_info,'teams_info':teams_info,'positions_info':positions_info}
        return dict_data

    @task()
    def transform_teams(relevant_data:json)->pl.DataFrame:
        teams_info=relevant_data["teams_info"]
        teams_info_df=pl.DataFrame(teams_info)
        teams_info_df=teams_info_df.select(pl.col("id"),pl.col("name"),pl.col("code"),pl.col("position")).sort(pl.col('position'))
        teams_info_df=teams_info_df.rename({'id':'team_id','code':'code_id'})

        teams_bytes=teams_info_df.to_dicts()
        return teams_bytes
    @task()
    def load_teams_in_postgres(teams_bytes:list,table_name:str):
        try:
            conn = psycopg2.connect(
            database=os.getenv('POSTGRES_DB'),
            host=os.getenv('POSTGRES_HOST', 'host.docker.internal'),
            user=os.getenv('POSTGRES_USER'),
            password=os.getenv('POSTGRES_PASSWORD'),
            options=f"-c search_path={os.getenv('POSTGRES_SCHEMA', 'public')}"
        )
            print("Connected to PostgreSQL database")
        except Exception as e:
            print("Error while connecting to PostgreSQL", e)
            return
        cursor=conn.cursor()
        columns = teams_bytes[0].keys()
        values = [[value for value in record.values()] for record in teams_bytes]
        query = f"INSERT INTO {table_name} ({','.join(columns)}) VALUES %s"
        execute_values(cursor, query, values)
        conn.commit()
        cursor.close()
        conn.close()
    raw_data=extract()
    relevant_data=only_get_relevant_data(raw_data)
    teams_bytes=transform_teams(relevant_data)
    load_teams_in_postgres(teams_bytes=teams_bytes,table_name='teams')

        

    

dag=fpl_data_processing_dag()
