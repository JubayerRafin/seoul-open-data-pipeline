FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY pyproject.toml README.md ./
COPY src ./src
COPY dashboard ./dashboard
COPY .streamlit ./.streamlit
COPY dbt ./dbt
RUN pip install --no-cache-dir --no-deps .

ENV SEOUL_DATA_DIR=/data SERVING_DB=/data/serving.duckdb
EXPOSE 8501
CMD ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.headless=true"]
