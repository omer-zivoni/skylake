# One image for every service that runs our code: producer, and later the Spark jobs
# and the API. Different commands, same image — one Dockerfile, one dependency set,
# one rebuild.
#
# Python 3.10 is pinned deliberately: PySpark 3.5 (added in Step 2) is not happy on 3.12,
# and matching the host interpreter keeps local pytest runs identical to container runs.
FROM python:3.10-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN pip install --no-cache-dir uv

# Dependencies are installed before the source is copied, so editing a .py file does not
# invalidate the dependency layer and rebuilds stay fast.
COPY pyproject.toml README.md ./
RUN mkdir -p src/skylake && touch src/skylake/__init__.py \
    && uv pip install --system --no-cache .

COPY src ./src
RUN uv pip install --system --no-cache --no-deps .

ENTRYPOINT ["python", "-m", "skylake.cli"]
CMD ["--help"]
