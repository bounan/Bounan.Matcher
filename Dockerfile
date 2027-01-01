FROM ghcr.io/astral-sh/uv:0.14.0 AS uv

FROM nvidia/cuda:13.5.1-cudnn-devel-ubuntu24.04@sha256:4911635169eb95f61de7336c29d8cef4990505b423491c45c0a6c3518d8c37ef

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
