FROM apache/spark:3.5.3-python3
USER root
RUN pip install --no-cache-dir psycopg2-binary \
 && mkdir -p /opt/checkpoints /opt/ivy \
 && chown -R spark:spark /opt/checkpoints /opt/ivy
USER spark