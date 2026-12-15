
# Full JDK for Spark, MapReduce, and Java-based execution.
FROM eclipse-temurin:21-jdk-jammy AS java-runtime

# Python application runtime.
FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    JAVA_HOME=/opt/java/openjdk \
    PATH="/opt/java/openjdk/bin:${PATH}" \
    APP_HOME=/app \
    DATA_DIR=/app/data \
    RESULTS_DIR=/app/results

# Install Java runtime and basic diagnostic utilities.
COPY --from=java-runtime /opt/java/openjdk /opt/java/openjdk

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR ${APP_HOME}

# Install Python dependencies.
COPY requirements.txt .

RUN python -m pip install --no-cache-dir --upgrade pip \
    && python -m pip install --no-cache-dir -r requirements.txt

# Create a non-root application user.
RUN groupadd --system app \
    && useradd --system --gid app --home-dir ${APP_HOME} app \
    && mkdir -p ${DATA_DIR} ${RESULTS_DIR} \
    && chown -R app:app ${APP_HOME}

# Copy application source.
COPY --chown=app:app . .

USER app

EXPOSE 8000

CMD ["uvicorn", "backend.app.main:app", "--host", "0.0.0.0", "--port", "8000"]
