# syntax=docker/dockerfile:1
FROM python:3.12-slim AS base

# 시스템 종속성 최소화
RUN apt-get update && apt-get install -y --no-install-recommends \
        tzdata \
    && rm -rf /var/lib/apt/lists/*

ENV TZ=Asia/Seoul
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

# 비루트 사용자
RUN groupadd -r collector && useradd -r -g collector collector

WORKDIR /app

# 의존성 먼저 설치 (캐시 레이어 분리)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 소스 복사
COPY collector.py universe.py main.py ./

# 데이터 디렉토리 생성 및 권한 설정
RUN mkdir -p /data /app/logs && chown -R collector:collector /data /app/logs /app

USER collector

# 헬스체크: 프로세스가 살아있는지 확인 (Python이 실행 중이면 OK)
HEALTHCHECK --interval=60s --timeout=10s --start-period=30s --retries=3 \
    CMD python -c "import os; os.kill(1, 0)" || exit 1

# 데이터 볼륨 마운트 포인트
VOLUME ["/data"]

# 기본 환경변수
ENV DB_PATH=/data/snapshots.db
ENV LOG_DIR=/app/logs
ENV LOG_LEVEL=INFO
ENV DRY_RUN=false
ENV PREVENT_LOOP=false

ENTRYPOINT ["python", "main.py"]
