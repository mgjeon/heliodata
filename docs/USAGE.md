# HELIODATA 사용법

이 PC에서 공개 태양·우주날씨 자료는 `heliodata.lookup`으로 찾는다. 이미 보관된 자료는 NRT 보충과 별개로 이용할 수 있다.

## 보유 자료 조회

아래 명령은 다른 프로젝트의 작업 폴더에서도 실행할 수 있다.

```powershell
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.lookup nearest hmi.M_720s 2010-06-30T23:59:34.277Z --tolerance 1 --segment magnetogram
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.lookup scene 2010-07-01T00:00:00Z
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.lookup ephemeris ace 2010
```

- `nearest`는 지정한 허용 오차 안에서 가장 가까운 관측 레코드를 찾는다. `--tolerance`는 초 단위다.
- `scene`은 한 시각의 SDO 자료를 채널과 제품별로 반환한다. 일부 항목의 결과는 비어 있을 수 있다.
- `ephemeris`는 지정한 우주선과 연도의 JPL Horizons 자료를 찾는다.

결과에 절대 경로, 바이트 수, SHA-256, 파일 식별자(JSOC는 DRMS ID), 관측 시각이 포함된다. 관측 시각이 없는 제품은 해당 값이 비어 있다. 반환된 경로로 원본을 연다.

## 없는 자료 요청

HELIODATA 작업 공간에 수집을 요청한다. 제공처나 제품명, 필요한 시각 또는 기간, 채널·세그먼트나 필요한 파일 목록, 예상 수량과 사용 목적을 적는다. 카탈로그에 이미 있는 파일은 재사용한다. 새 제공처 주소를 추가해야 하면 HELIODATA에서 범위와 이유를 정리해 사용자에게 `approvals.toml` 등록을 요청한다.

## 읽기 전용과 대량 읽기

- 다른 프로젝트는 `D:/raw`, `E:/raw`, `F:/raw`와 카탈로그를 읽기 전용으로 사용한다. 산출물은 각 프로젝트의 경로에 쓴다. 시험에서도 운영 경로를 쓰기로 열지 않는다.
- 조회는 `heliodata.lookup`을 사용한다. 추가 조회가 필요하면 운영 카탈로그 `E:/raw/manifests/raw-catalog.sqlite3`를 `mode=ro`로 열어 `SELECT`만 실행한다. 원본 폴더를 직접 훑지 않는다.
- 한 번에 100 MB를 초과하거나 파일 100개를 초과해 읽으면 대량 읽기다. 시작 전에 HELIODATA 주 세션에 알린다. 드라이브마다 모든 프로젝트를 합쳐 한 세션만 실행하고 50 MB/s 이하로 읽는다.
- D:에서는 동시에 여는 파일을 4개 이하로 두고 무작위 읽기를 몰아서 하지 않는다. F:는 NRT 수집기가 계속 쓰는 드라이브이므로 다른 프로젝트는 읽기만 한다.

드라이브 역할과 검증 기록은 [안정화 기록](STABILITY.md)에 있다.
