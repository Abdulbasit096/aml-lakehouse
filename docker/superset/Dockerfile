FROM apache/superset:6.1.0
USER root
RUN . /app/.venv/bin/activate && uv pip install "pyhive[hive_pure_sasl]==0.7.0"
COPY superset_config.py /app/pythonpath/superset_config.py
USER superset
