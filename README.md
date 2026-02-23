# Korea2 — KIS 데이터 수집기 (클라우드 배포용)

KIS WebSocket API를 이용해 KOSPI 시가총액 상위 20개 종목의  
실시간 Tick/Depth 데이터를 SQLite에 수집하는 **린(Lean) 컨테이너**입니다.

장 영업 시간(09:00~15:30 KST, 평일)에만 자동으로 동작합니다.  
추론·거래·분석 기능은 포함하지 않아 CPU 소비가 매우 낮습니다.

---

## 디렉토리 구조

```
korea2/
├── collector.py       # KIS WebSocket 수집기, BinAggregator, SnapshotStore
├── universe.py        # KOSPI TOP20 종목 리스트
├── main.py            # 진입점 (장 시간 제어 + 파이프라인)
├── test_collector.py  # 단위 테스트
├── requirements.txt   # 최소 의존성 (추론 라이브러리 제외)
├── Dockerfile
├── docker-compose.yml
└── .env.example
```

---

## 빠른 시작

### 1. 환경 변수 설정

```bash
cp .env.example .env
# .env 파일에 KIS_APP_KEY, KIS_APP_SECRET 입력
```

### 2. 로컬 실행 (venv)

```bash
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
python main.py
```

### 3. Docker 로컬 실행

```bash
docker compose up --build
# 또는 드라이런 (WebSocket 연결 없이 설정 확인)
docker run --rm --env-file .env -e DRY_RUN=true korea2-collector:local
```

---

## Google Cloud 배포 (Cloud Run + Cloud Scheduler)

### 이미지 빌드 및 푸시

```bash
PROJECT=your-gcp-project-id
IMAGE=asia-northeast3-docker.pkg.dev/$PROJECT/korea2/collector

docker build -t $IMAGE .
docker push $IMAGE
```

### Cloud Run 서비스 배포

```bash
gcloud run deploy korea2-collector \
  --image $IMAGE \
  --region asia-northeast3 \
  --no-allow-unauthenticated \
  --min-instances 0 \
  --max-instances 1 \
  --memory 512Mi \
  --cpu 1 \
  --timeout 28800 \
  --set-env-vars "KIS_APP_KEY=...,KIS_APP_SECRET=...,KIS_WS_URL=wss://ops.koreainvestment.com:4611" \
  --set-env-vars "DB_PATH=/data/snapshots.db,PREVENT_LOOP=true" \
  --mount type=cloud-storage,bucket=your-bucket,mount-path=/data
```

> **팁**: `--mount` 대신 Filestore(NFS) 또는 GCE에서 Persistent Disk를 마운트해도 됩니다.

### Cloud Scheduler 설정 (매일 08:55 KST에 컨테이너 기동)

```bash
# Cloud Run 서비스 URL 확인
SERVICE_URL=$(gcloud run services describe korea2-collector \
  --region asia-northeast3 --format 'value(status.url)')

gcloud scheduler jobs create http korea2-daily-trigger \
  --location asia-northeast3 \
  --schedule "55 8 * * 1-5" \
  --time-zone "Asia/Seoul" \
  --uri "$SERVICE_URL" \
  --oidc-service-account-email "scheduler@$PROJECT.iam.gserviceaccount.com" \
  --attempt-deadline 60s
```

> 컨테이너는 `PREVENT_LOOP=true`일 때 장 마감(15:30 KST) 후 스스로 종료됩니다.  
> Cloud Scheduler가 다음 평일 08:55에 다시 기동합니다.

---

## 환경 변수

| 변수 | 기본값 | 설명 |
|------|-------|------|
| `KIS_APP_KEY` | (필수) | KIS API App Key |
| `KIS_APP_SECRET` | (필수) | KIS API App Secret |
| `KIS_WS_URL` | (필수) | KIS WebSocket URL |
| `KIS_SYMBOLS` | TOP20 | 쉼표 구분 종목 코드 (비우면 TOP20) |
| `DB_PATH` | `data/snapshots.db` | SQLite 저장 경로 |
| `LOG_LEVEL` | `INFO` | 로그 레벨 |
| `DRY_RUN` | `false` | true면 WebSocket 연결 없이 확인 후 종료 |
| `PREVENT_LOOP` | `false` | true면 한 세션 후 프로세스 종료 (Cloud Run용) |

---

## 수집 데이터 스키마 (SQLite)

| 테이블 | 설명 |
|--------|------|
| `bin_snapshots` | 1초 OHLCV + 호가 불균형 (종목별, 시간별) |
| `raw_ticks` | 원천 체결 틱 (가격, 수량, 방향) |
| `orderbook_snapshots` | 10단계 호가 스냅샷 |

---

## 테스트

```bash
pip install pytest pytest-asyncio
pytest test_collector.py -v
```
