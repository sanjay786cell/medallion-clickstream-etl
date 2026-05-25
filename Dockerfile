# Use a slim Python base image
FROM python:3.10-slim

# Install system dependencies (Java for Spark, gcc for some wheels)
RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jdk \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy only requirements first for caching
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Copy the rest of the project
COPY . .

# Expose Airflow web UI
EXPOSE 8080

# Airflow environment variables
ENV AIRFLOW_HOME=/app/airflow
ENV AIRFLOW__CORE__LOAD_EXAMPLES=False

# Initialise Airflow DB on container start and launch the webserver & scheduler in standalone mode
# (Airflow 2.8+ includes the "standalone" command which runs both components)
CMD ["airflow", "standalone"]
