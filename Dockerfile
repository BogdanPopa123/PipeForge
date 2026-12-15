# One image for everything: pf CLI, API, dashboard, Spark driver, Spark master and workers
# (same Python + same Spark everywhere = no version drift between driver and executors).
FROM python:3.11-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
    && rm -rf /var/lib/apt/lists/*
ENV PYTHONUNBUFFERED=1
# JAVA_HOME differs per CPU architecture; resolve it at build time
RUN ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

WORKDIR /workspace
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir "pyspark==3.5.3" -e ".[all,kafka,s3]"
ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark PATH="/usr/local/lib/python3.11/site-packages/pyspark/bin:${PATH}"

CMD ["pf", "--help"]
