# Start from the official Airflow image
FROM apache/airflow:2.8.0

# Switch to the root user to install system-level packages
USER root

# Install build-essentials (good for compiling some Python libraries)
RUN apt-get update && apt-get install -y build-essential

# Switch back to the airflow user
USER airflow

# Install all Python libraries at once
RUN pip install --no-cache-dir \
    "yfinance==0.2.37" \
    "multitasking==0.0.11" \
    "kafka-python" \
    "crate" \
    "pandas" \
    "fpdf" \
    "requests" \
    "urllib3"