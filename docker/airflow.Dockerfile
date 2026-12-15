# Apache Airflow with PipeForge available as `pf`.
# PipeForge lives in its own virtualenv so its dependencies never fight Airflow's pinned ones.
FROM apache/airflow:2.10.5-python3.11

COPY --chown=airflow:root pyproject.toml README.md /opt/pipeforge/
COPY --chown=airflow:root src /opt/pipeforge/src
RUN python -m venv /home/airflow/pf-venv \
    && /home/airflow/pf-venv/bin/pip install --no-cache-dir "/opt/pipeforge[ml]" \
    && mkdir -p /home/airflow/.local/bin \
    && ln -s /home/airflow/pf-venv/bin/pf /home/airflow/.local/bin/pf
