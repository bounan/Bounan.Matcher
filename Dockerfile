FROM ghcr.io/astral-sh/uv:0.14.0@sha256:63f073253f2826c7776cfd6072c08003422c4ada0ed87c7edc734ad2358f2c7f AS uv

FROM nvidia/cuda:12.9.2-cudnn-devel-ubuntu24.04@sha256:5a480db8cbf90098ca816d7e77f07ce5cb4c43353530b6a84915c2dd99c4e0b6

ARG DEBIAN_FRONTEND=noninteractive

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV UV_PYTHON_INSTALL_DIR=/opt/python
ENV UV_PYTHON_PREFERENCE=only-managed
ENV PATH="/opt/venv/bin:${PATH}"

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        ffmpeg \
    && rm -rf /var/lib/apt/lists/*

COPY --from=uv /uv /usr/local/bin/uv

RUN uv python install 3.15.3 \
    && uv venv --python 3.15.3 /opt/venv

COPY Matcher/requirements.txt /app/Matcher/requirements.txt
RUN uv pip install --python /opt/venv/bin/python --no-cache -r /app/Matcher/requirements.txt

WORKDIR /app

COPY Common /app/Common
COPY Matcher /app/Matcher
COPY runner.py /app/runner.py

RUN useradd -m -d /home/worker -s /bin/bash worker \
    && chown -R worker:worker /app /home/worker /opt/venv

USER worker

CMD ["python", "/app/runner.py"]
