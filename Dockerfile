FROM python:3.12-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir . && useradd --system --uid 10001 --create-home coach
USER 10001
ENV COACHING_DATA_DIR=/data
VOLUME ["/data"]
ENTRYPOINT ["coaching"]
CMD ["status"]
