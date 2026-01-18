# Data Pipeline Optimizer

## 🎯 프로젝트 개요

대용량 CTI 데이터(7억건, 1.8TB) 처리 파이프라인 최적화 프로젝트

**핵심 성과:**
- 처리 시간 **80% 단축** (최대 3일 → 5-6시간)
- 월 비용 **50% 절감** (400만원 → 200만원)
- Spot VM 활용으로 비용 효율화
- Elasticsearch search_after 병렬 처리 최적화

## 🏗️ 아키텍처

```
MainDB → Redis (동기화) → Elasticsearch → Parquet → GCS → MMDB
         (9개 테이블)      (7억건 검색)    (1.8TB)
```

**데이터 플로우:**
1. MainDB 9개 테이블 → Redis 동기화 (19:00 KST)
2. Redis → Elasticsearch 병렬 쿼리 (64 Workers)
3. Elasticsearch → Parquet 변환 (Snappy 압축)
4. Parquet → GCS 업로드
5. GCS → MMDB 변환 (MaxMind DB)

## 🛠️ 기술 스택

| 카테고리 | 기술 |
|---------|------|
| 데이터베이스 | MySQL, Redis |
| 검색 엔진 | Elasticsearch |
| 데이터 포맷 | Parquet (Snappy) |
| 스토리지 | Google Cloud Storage |
| 오케스트레이션 | Kubernetes (CronJob) |
| 인프라 | GKE Spot VM |
| 언어 | Python 3.11+ |

## 🔥 문제 해결 과정

자세한 내용은 [docs/problem-solving.md](docs/problem-solving.md) 참고

### 주요 해결 과제
1. Spot VM Preemption으로 작업 유실 → 체크포인트 저장
2. Parquet 생성 시 메모리 부족 → 청크 단위 처리
3. Redis 동기화 락 충돌 → 분산 락 구현
4. 서브넷 /16 처리 시 타임아웃 → /19~/21 분할 처리
5. GCS 업로드 실패 → 재시도 로직 구현

## 📊 성과 비교

| 항목 | AS-IS | TO-BE | 개선율 |
|------|-------|-------|--------|
| 처리 시간 | 최대 3일 | 5-6시간 | **80% 단축** |
| 월 비용 | 400만원 | 200만원 | **50% 절감** |
| 데이터 규모 | - | 1.8TB / 7억건 | - |
| Worker 수 | 수동 조정 | 64개 자동 관리 | - |
| Spot VM 활용 | 없음 | 100% Spot | - |

## 📂 프로젝트 구조

```
data-pipeline-optimizer/
├── docs/                    # 문서
│   ├── architecture.md      # 아키텍처
│   ├── problem-solving.md   # 문제 해결
│   ├── cost-analysis.md     # 비용 분석
│   └── performance-tuning.md # 성능 튜닝
│
├── architecture/            # 아키텍처 다이어그램
│   ├── data-flow.md
│   └── diagrams/
│
├── redis-sync/              # MainDB → Redis 동기화
│   ├── sync_daemon.py
│   ├── table_config.yaml    # 9개 테이블 설정
│   └── performance_test.py
│
├── es-worker/               # Elasticsearch 병렬 처리
│   ├── manager.py           # Worker 관리
│   ├── worker.py            # search_after 처리
│   ├── subnet_splitter.py   # /16 분할
│   └── checkpoint.py        # Spot 대응
│
├── parquet-generator/       # Parquet 변환
│   ├── generator.py
│   ├── schema.py
│   └── uploader.py
│
├── k8s/                     # Kubernetes 리소스
│   ├── cronjobs/           # Redis, Parquet CronJob
│   ├── spot-vm/            # Spot VM 설정
│   └── statefulsets/       # Redis StatefulSet
│
└── scripts/                 # 유틸리티
    ├── benchmark.sh
    ├── cost-calculator.py
    └── manual-run.sh
```

## 🚀 Quick Start

```bash
# Redis 동기화 (수동 실행)
python redis-sync/sync_daemon.py

# Parquet 생성 (수동 실행)
./scripts/manual-run.sh

# 비용 계산
python scripts/cost-calculator.py
```

## 📈 성능 최적화 포인트

### 1. Elasticsearch search_after 병렬 처리
- 64개 Worker로 병렬 쿼리
- batch_size: 5000 (sweet spot)
- 커서 기반 페이징으로 Deep Pagination 회피

### 2. Spot VM 활용
- On-demand 대비 60-90% 저렴
- Preemption 대응: 체크포인트 저장
- 중단 지점부터 재시작 가능

### 3. 서브넷 분할 처리
- /16 → /19~/21 분할
- 타임아웃 방지
- 병렬 처리 효율 향상

## 📖 추가 문서

- [비용 분석](docs/cost-analysis.md)
- [성능 튜닝 기록](docs/performance-tuning.md)
- [데이터 플로우](architecture/data-flow.md)

## 📫 Contact

프로젝트 관련 문의: [Your Email]
