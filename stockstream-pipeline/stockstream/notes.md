creating folder structure :

./ingestion/yfinance_api/routers/trades.py
./orchestration/Dockerfile
./orchestration/dags/ingestion_dag.py
./orchestration/dags/processing_dag.py
./orchestration/docker-compose.yml
./orchestration/requirements.txt
./processing/kafka_consumer/consumer.py
./processing/kafka_consumer/requirements.txt


./.env
./.env.example
./.gitignore
./README.md
./ingestion/kafka_producer/producer.py
./ingestion/kafka_producer/requirements.txt
./ingestion/yfinance_api/__pycache__/main.cpython-312.pyc
./ingestion/yfinance_api/core/__pycache__/config.cpython-312.pyc
./ingestion/yfinance_api/core/config.py
./ingestion/yfinance_api/main.py
./ingestion/yfinance_api/models/__pycache__/schemas.cpython-312.pyc
./ingestion/yfinance_api/models/schemas.py
./ingestion/yfinance_api/requirements.txt
./ingestion/yfinance_api/routers/__pycache__/fundamentals.cpython-312.pyc
./ingestion/yfinance_api/routers/__pycache__/quotes.cpython-312.pyc
./ingestion/yfinance_api/routers/__pycache__/trades.cpython-312.pyc
./ingestion/yfinance_api/routers/fundamentals.py
./ingestion/yfinance_api/routers/quotes.py


# Steps :

Core / config.py : its the main file for all our core configuration 
- make changes to add new tickers
- use pydantic for data validation


after this : create .env ( and update cluster and s3 details)

create new cluster on confluent
create new s3 bucket and IAM user credentials 
update all details in .env file


next comes : schemas.py
- schemas.py always comes next to config

# run commands 

run requirements.txt

python3 -m uvicorn main:app --host 0.0.0.0 --port 8000
python3 -m uvicorn main:app --host 0.0.0.0 --port 8000 --reload

source .venv/bin/activate
cd FASTAPI_KAFKA_S3/stockstream/

to run only dbt transformation :

we need to load .env first :
Option 1: Temporarily load .env in this terminal session
From the project root (where .env is):
export $(grep -v '^#' .env | xargs)

Then run:

dbt debug --project-dir transformation/stockstream
dbt run --project-dir transformation/stockstream