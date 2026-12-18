FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY sfsync ./sfsync
RUN pip install --no-cache-dir --no-deps .
USER nobody
ENTRYPOINT ["sfsync", "--config", "/config/config.yaml"]
CMD ["run"]
