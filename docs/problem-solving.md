# 문제 해결 과정

Data Pipeline Optimizer 구축 과정에서 마주친 주요 문제와 해결 방법을 기록합니다.

---

## 문제 1: Spot VM Preemption으로 작업 유실

### 상황
- GKE Spot VM이 갑자기 종료되면 진행 중인 작업 전부 유실
- Elasticsearch 병렬 쿼리 중 중단 → 처음부터 다시 시작
- 데이터 규모가 커서 재시작 비용 큼

### 원인 분석
- Spot VM은 언제든 회수 가능 (Preemptible)
- 24시간 제한 또는 GCP 리소스 부족 시 강제 종료
- 작업 진행 상태를 저장하지 않음

### 해결 방법
**체크포인트 저장:**
```python
# search_after 커서를 주기적으로 저장
checkpoint = {
    "last_cursor": search_after_value,
    "processed_count": count,
    "timestamp": now()
}
save_to_redis(checkpoint_key, checkpoint)
```

**재시작 로직:**
```python
# 재시작 시 체크포인트부터 이어서 진행
checkpoint = load_from_redis(checkpoint_key)
if checkpoint:
    search_after = checkpoint["last_cursor"]
    start_from_checkpoint(search_after)
```

### 결과
- Spot VM 종료 시에도 중단 지점부터 재시작
- 데이터 처리 손실 0%
- 비용 절감 유지 (Spot VM 계속 활용)

---

## 문제 2: Parquet 생성 시 메모리 부족

### 상황
- 7억건 데이터를 한 번에 Parquet으로 변환하려 하면 OOM
- Pod Memory Limit 초과로 Killed

### 원인 분석
- Parquet Writer가 내부적으로 버퍼링
- Row Group 크기가 너무 크면 메모리 폭증

### 해결 방법
**청크 단위 처리:**
```python
# 1000만건씩 분할 처리
CHUNK_SIZE = 10_000_000

for offset in range(0, total_count, CHUNK_SIZE):
    chunk_data = fetch_chunk(offset, CHUNK_SIZE)
    write_parquet(f"part_{offset}.parquet", chunk_data)
```

**Row Group 크기 조정:**
```python
pq.write_table(
    table,
    file_path,
    row_group_size=100_000,  # 작게 설정
    compression="snappy"
)
```

### 결과
- OOM 발생 0건
- 메모리 사용량 안정화
- 여러 Parquet 파일로 분산 저장

---

## 문제 3: Redis 동기화 락 충돌

### 상황
- MainDB → Redis 동기화 시 여러 CronJob이 동시 실행
- 동일 키에 대한 쓰기 충돌 발생

### 원인 분석
- Kubernetes CronJob의 동시성 제어 부재
- Redis에 락 메커니즘 없음

### 해결 방법
**분산 락 구현:**
```python
# Redis SETNX를 이용한 분산 락
def acquire_lock(key, timeout=300):
    lock_key = f"lock:{key}"
    acquired = redis.setnx(lock_key, "locked")
    if acquired:
        redis.expire(lock_key, timeout)
    return acquired

if acquire_lock("sync_job"):
    try:
        perform_sync()
    finally:
        release_lock("sync_job")
```

**CronJob concurrencyPolicy:**
```yaml
apiVersion: batch/v1
kind: CronJob
spec:
  concurrencyPolicy: Forbid  # 중복 실행 방지
```

### 결과
- 락 충돌 0건
- 안정적인 동기화

---

## 문제 4: 서브넷 /16 처리 시 타임아웃

### 상황
- /16 서브넷 (65,536 IP) 쿼리 시 Elasticsearch 타임아웃
- 대규모 범위 검색의 한계

### 원인 분석
- /16은 너무 큰 범위
- Elasticsearch 쿼리 타임아웃 기본 30초

### 해결 방법
**서브넷 분할:**
```python
def split_subnet(cidr):
    """
    /16 → /19 (8개) 또는 /21 (32개)로 분할
    """
    if cidr.endswith("/16"):
        return split_into_slash19(cidr)
    return [cidr]

# 분할된 서브넷별로 병렬 쿼리
for subnet in split_subnet("10.0.0.0/16"):
    query_elasticsearch(subnet)
```

### 결과
- 타임아웃 발생 0건
- 쿼리 시간 단축

---

## 문제 5: GCS 업로드 실패 재시도 로직

### 상황
- 네트워크 불안정으로 GCS 업로드 간헐적 실패
- 대용량 파일 (수 GB) 업로드 시 실패 시 처음부터 재시도

### 원인 분석
- GCS 클라이언트 기본 재시도 로직 부족
- Resumable Upload 미사용

### 해결 방법
**Resumable Upload + 재시도:**
```python
from google.cloud.storage import Client
from google.api_core import retry

@retry.Retry(predicate=retry.if_transient_error)
def upload_to_gcs(file_path, bucket_name, blob_name):
    client = Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)
    
    blob.upload_from_filename(
        file_path,
        timeout=3600,
        # Resumable upload 자동 활성화 (5MB 이상)
    )
```

### 결과
- 업로드 실패율 감소
- 네트워크 오류 자동 복구

---

## 성능 튜닝 요약

### Elasticsearch
- `batch_size`: 5000 (sweet spot)
- `search_after` 사용 (scroll 대신)
- 64개 Worker 병렬 쿼리

### Parquet
- `row_group_size`: 100,000
- `compression`: snappy (빠른 압축/해제)
- 청크 단위 처리 (10M rows/chunk)

### Spot VM
- Preemption 대응: 체크포인트
- 비용 절감: 60-90%

---

## 개선 아이디어

- [ ] Airflow/Prefect로 워크플로우 관리
- [ ] Delta Lake 도입 검토
- [ ] 실시간 스트리밍 파이프라인 (Kafka + Flink)
- [ ] dbt로 데이터 변환 관리

---

**마지막 업데이트:** 2026-01-XX
