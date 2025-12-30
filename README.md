# Apache Airflow Tutorial: Building an ETL Pipeline for Fantasy Premier League Data

Welcome to this hands-on Apache Airflow tutorial! This project demonstrates how to build a production-grade data pipeline that extracts Fantasy Premier League data from an API, transforms it, and loads it into PostgreSQL.

## What You'll Learn

This tutorial covers:
- Setting up Apache Airflow 3.0.1 with Docker Compose
- Building ETL pipelines using the TaskFlow API
- Working with modern data tools (Polars for fast data transformation)
- Connecting Airflow to external databases
- Managing distributed task execution with Celery

## Project Overview

This pipeline fetches real-time Fantasy Premier League data and processes team information into a PostgreSQL database. It runs daily and demonstrates the core concepts of workflow orchestration.

### The Data Pipeline

The DAG (`fpl_data_processing`) performs three key operations:

1. **Extract**: Pulls data from the FPL API (https://fantasy.premierleague.com/api/bootstrap-static/)
2. **Transform**: Uses Polars to select and reshape team data (team names, codes, positions)
3. **Load**: Inserts the processed data into a PostgreSQL table

## Architecture

The setup uses Docker Compose to orchestrate multiple services:

- **PostgreSQL**: Stores Airflow metadata and your data
- **Redis**: Message broker for Celery task distribution
- **Airflow API Server**: REST API for programmatic access (port 8080)
- **Scheduler**: Triggers DAG runs on schedule
- **DAG Processor**: Parses and processes DAG files
- **Celery Workers**: Execute tasks in parallel
- **Triggerer**: Handles deferred tasks

This mirrors production Airflow architectures with the CeleryExecutor for scalability.

## Getting Started

### Prerequisites

- Docker Desktop installed
- At least 4GB RAM allocated to Docker
- PostgreSQL database for loading data (or use the included Airflow PostgreSQL)

### Setup Steps

1. **Clone and navigate to the project**:
   ```bash
   cd airflow-docker
   ```

2. **Configure environment variables**:
   ```bash
   cd airflow-docker
   cp .env.example .env
   ```
   Then edit `.env` with your actual database credentials. **Never commit this file to git!**

3. **Start Airflow**:
   ```bash
   docker-compose up -d
   ```

   This initializes the database, creates an admin user, and starts all services.

4. **Access the Airflow UI**:
   - URL: http://localhost:8080
   - Default credentials: `airflow` / `airflow`

5. **Enable and run the DAG**:
   - Find `fpl_data_processing` in the DAGs list
   - Toggle it on
   - Trigger a manual run or wait for the daily schedule

### Project Structure

```
airflow-docker/
├── dags/
│   └── run_dag.py          # FPL ETL pipeline
├── logs/                   # Task execution logs
├── plugins/                # Custom Airflow plugins
├── config/                 # Airflow configuration
├── docker-compose.yaml     # Service orchestration
└── .env                    # Environment variables
```

## The DAG Deep Dive

The `run_dag.py` file showcases Airflow's TaskFlow API (the modern, decorator-based approach):

```python
@dag(
    dag_id='fpl_data_processing',
    schedule='@daily',
    catchup=False,
    tags=['fpl','data','processing'],
)
def fpl_data_processing_dag():
    # Tasks defined with @task decorator
    ...
```

### Key Features Demonstrated

- **TaskFlow API**: Clean, Pythonic task definitions using decorators
- **Automatic dependency management**: Return values pass data between tasks
- **Type hints**: Makes data flow explicit and self-documenting
- **Modern data tools**: Polars for 10-100x faster data processing than pandas
- **Database operations**: Direct PostgreSQL connections with psycopg2

## Building Your Own DAG

Want to create your own pipeline using different FPL data? Here's how!

### Exploring the FPL API

The FPL API provides rich data beyond teams. Visit https://fantasy.premierleague.com/api/bootstrap-static/ to see available data:

- **elements**: Player statistics (goals, assists, prices, form)
- **teams**: Team information (already used in this project)
- **element_types**: Position types (Goalkeeper, Defender, Midfielder, Forward)
- **events**: Gameweek information
- **fixtures**: Match schedules and results

### Creating Database Tables

Before loading data, you'll need to create tables. Here are two approaches:

#### Option 1: Using SQLAlchemy with Declarative Models

Create a new file `airflow-docker/dags/models.py`:

```python
from sqlalchemy import create_engine, Column, Integer, String, Float, Boolean
from sqlalchemy.ext.declarative import declarative_base
import os

Base = declarative_base()

class Player(Base):
    __tablename__ = 'players'

    player_id = Column(Integer, primary_key=True)
    first_name = Column(String(100))
    second_name = Column(String(100))
    team_id = Column(Integer)
    position = Column(Integer)
    now_cost = Column(Float)
    total_points = Column(Integer)
    goals_scored = Column(Integer)
    assists = Column(Integer)

# Create tables
def create_tables():
    db_user = os.getenv('POSTGRES_USER')
    db_password = os.getenv('POSTGRES_PASSWORD')
    db_host = os.getenv('POSTGRES_HOST', 'host.docker.internal')
    db_name = os.getenv('POSTGRES_DB')

    engine = create_engine(
        f'postgresql://{db_user}:{db_password}@{db_host}/{db_name}'
    )
    Base.metadata.create_all(engine)
```

#### Option 2: Using cursor.execute() for Manual Table Creation

Add this as a task in your DAG:

```python
@task()
def create_players_table():
    import psycopg2
    import os

    conn = psycopg2.connect(
        database=os.getenv('POSTGRES_DB'),
        host=os.getenv('POSTGRES_HOST', 'host.docker.internal'),
        user=os.getenv('POSTGRES_USER'),
        password=os.getenv('POSTGRES_PASSWORD'),
        options=f"-c search_path={os.getenv('POSTGRES_SCHEMA', 'public')}"
    )

    cursor = conn.cursor()

    create_table_query = """
    CREATE TABLE IF NOT EXISTS players (
        player_id INTEGER PRIMARY KEY,
        first_name VARCHAR(100),
        second_name VARCHAR(100),
        team_id INTEGER,
        position INTEGER,
        now_cost FLOAT,
        total_points INTEGER,
        goals_scored INTEGER,
        assists INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """

    cursor.execute(create_table_query)
    conn.commit()
    cursor.close()
    conn.close()
```

### Example: Players Data Pipeline

Here's a complete example DAG for player data:

```python
from airflow.decorators import dag, task
import polars as pl
import requests
import os
from psycopg2.extras import execute_values
import psycopg2

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': 5
}

@dag(
    dag_id='fpl_players_pipeline',
    default_args=default_args,
    schedule='@weekly',
    catchup=False,
    tags=['fpl', 'players'],
)
def fpl_players_dag():

    @task()
    def extract_fpl_data():
        url = "https://fantasy.premierleague.com/api/bootstrap-static/"
        response = requests.get(url)
        return response.json()

    @task()
    def transform_players(data: dict) -> list:
        players = data['elements']
        df = pl.DataFrame(players)

        # Select and rename columns
        df = df.select([
            pl.col("id").alias("player_id"),
            pl.col("first_name"),
            pl.col("second_name"),
            pl.col("team").alias("team_id"),
            pl.col("element_type").alias("position"),
            pl.col("now_cost"),
            pl.col("total_points"),
            pl.col("goals_scored"),
            pl.col("assists")
        ])

        return df.to_dicts()

    @task()
    def load_to_postgres(records: list, table_name: str = 'players'):
        conn = psycopg2.connect(
            database=os.getenv('POSTGRES_DB'),
            host=os.getenv('POSTGRES_HOST', 'host.docker.internal'),
            user=os.getenv('POSTGRES_USER'),
            password=os.getenv('POSTGRES_PASSWORD'),
            options=f"-c search_path={os.getenv('POSTGRES_SCHEMA', 'public')}"
        )

        cursor = conn.cursor()
        columns = records[0].keys()
        values = [[record[col] for col in columns] for record in records]

        query = f"INSERT INTO {table_name} ({','.join(columns)}) VALUES %s ON CONFLICT (player_id) DO UPDATE SET "
        query += ", ".join([f"{col} = EXCLUDED.{col}" for col in columns if col != 'player_id'])

        execute_values(cursor, query, values)
        conn.commit()
        cursor.close()
        conn.close()

    # Task dependencies
    data = extract_fpl_data()
    players = transform_players(data)
    load_to_postgres(players)

dag = fpl_players_dag()
```

### Setting Up Environment Variables

Add these to your `airflow-docker/.env` file:

```bash
# Database credentials for your data warehouse
POSTGRES_USER=your_username
POSTGRES_PASSWORD=your_password
POSTGRES_DB=your_database
POSTGRES_HOST=host.docker.internal
POSTGRES_SCHEMA=public
```

Then update `docker-compose.yaml` to pass these variables to containers (add under `environment` in `x-airflow-common`):

```yaml
POSTGRES_USER: ${POSTGRES_USER}
POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
POSTGRES_DB: ${POSTGRES_DB}
POSTGRES_HOST: ${POSTGRES_HOST:-host.docker.internal}
POSTGRES_SCHEMA: ${POSTGRES_SCHEMA:-public}
```

## Customization Ideas

Extend this pipeline by:

1. Adding more data transformations (player stats, fixture data)
2. Implementing data quality checks
3. Creating alerts on pipeline failures
4. Building dashboards from the loaded data
5. Scheduling at different intervals based on match days
6. Creating a players pipeline using the example above
7. Combining team and player data with SQL joins

## Security Best Practices

This project demonstrates proper credential management:

1. **Environment Variables**: Database credentials are stored in `.env` files, not hardcoded
2. **Git Ignore**: The `.env` file is excluded from version control
3. **Example Template**: Use `.env.example` as a template (safe to commit)
4. **Production**: For production environments, use secret management tools like:
   - AWS Secrets Manager
   - HashiCorp Vault
   - Kubernetes Secrets
   - Airflow Connections (stored encrypted in metadata DB)

## Troubleshooting

**Containers won't start**: Check Docker has enough resources allocated

**DAG not appearing**: Ensure no syntax errors in `run_dag.py` and check logs

**Database connection fails**: Verify connection strings and network settings (use `host.docker.internal` for host machine databases). Ensure environment variables are set correctly in `.env`

**Environment variables not loading**: Restart all containers after changing `.env`: `docker-compose down && docker-compose up -d`

**Tasks failing**: Check task logs in the Airflow UI under "Log" for each task instance

## What's Next?

- Explore the [official Airflow documentation](https://airflow.apache.org/docs/)
- Learn about different executors (Local, Celery, Kubernetes)
- Build more complex DAGs with branching and conditional logic
- Implement monitoring and alerting

## Resources

- [Airflow Docker Compose Setup](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html)
- [TaskFlow API Documentation](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html)
- [Fantasy Premier League API](https://fantasy.premierleague.com/api/bootstrap-static/)

## Branch 
- Do not hesitate to create branch and pull to create own dag & transformations using FPL data 

Built with Apache Airflow 3.0.1, Polars, and PostgreSQL