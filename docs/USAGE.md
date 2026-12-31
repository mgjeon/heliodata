# HELIODATA 사용법

수집과 보관 상태는 Paseo 데스크톱에서 **Ctrl+K → 이 프로젝트 페이지 열기**로 여는 [HELIODATA 연구 현황](http://localhost:3939/heliodata/)에서 본다.

HELIODATA는 공통 라이브러리다. 다른 프로젝트는 이 패키지의 명령을 직접 실행해 자료를 조회(`heliodata.lookup`)하고 수집(`heliodata.collect`)한다. HELIODATA 작업 세션에 요청하거나 알릴 일은 없다. 중복 수집 차단, 접속 허용 목록, JSOC 요청 제한, 대량 읽기 조율은 모두 코드가 맡는다.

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

## 제공처 목록 검색과 단일 파일 수집

`heliodata.search`는 로컬 보유 여부와 별개로 제공처 목록을 조회한다. 검색은 수집 잠금을 기다리지 않으며 FITS를 내려받지 않는다. 사용 가능한 제품 키는 `--help`에 나온다.

```powershell
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.search aia-193 2026-06-29T19:00:00Z 2026-06-29T21:00:00Z
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.search hmi-cr 2311 2313
```

UTC는 시작 포함, 종료 제외로 최대 7일이고 CR은 양끝을 포함해 최대 25개다. 출력 JSON 목록의 `name`이 파일 식별자다. `utc`는 JSOC 영상의 T_OBS, PHI·EUI·SECCHI·EIT·LASCO·Metis·ASPIICS의 목록상 시작 시각, GONG·ADAPT의 파일명 시각이다. 회전 지도는 `rotation`을 쓴다. EUI는 SIDC 일별 원격 목록과 보유한 Release 7.0 공식 명단의 교집합이다.

| 제품 키 | 검색 대상 |
| --- | --- |
| `mdi-m`, `mdi-ic` | JSOC의 SOHO/MDI `mdi.fd_M_96m_lev182`, `mdi.fd_Ic` data 세그먼트 |
| `eit-171`, `eit-195`, `eit-284`, `eit-304` | NRL Level 0.5 일별 c4 목록의 SOHO/EIT 전면 영상 |
| `lasco-c1`, `lasco-c2`, `lasco-c3` | NRL Level 0.5 일별 SOHO/LASCO 영상. C1은 1997-06-01 등 과거 날짜에서 조회 |
| `euvi-195`, `euvib-195` 등 | STEREO SSC의 A·B SECCHI/EUVI. 두 기체 모두 171·195·284·304 Å 지원 |
| `sta-cor1`, `sta-cor2`, `stb-cor1`, `stb-cor2` | STEREO SSC의 A·B SECCHI COR1·COR2 Level 0 개별 노출 |
| `metis-image`, `metis-tb`, `metis-pb` | SOAR의 Solar Orbiter/Metis L2 VL image·tB·pB 최신판 |
| `aspiics-l1`, `aspiics-l2`, `aspiics-bt`, `aspiics-pb` | P3SC에서 공개한 PROBA-3/ASPIICS L1·L2 광대역, L3 총밝기·편광밝기. 관측별로 공개 폴더에 있는 최신판만 표시 |

NRL 접속 실패 시 UMBRA 목록을 시도한다. EIT·LASCO의 과거 영상 한 건을 수집할 때 SOHO 수신 거리가 필요한 구형 FITS를 위해 해당 연도의 JPL Horizons SOHO 궤도표가 보관소에 없으면 한 파일을 함께 받는다. 올해 자료는 기존 궤도 수집 주기를 따른다. 궤도 미확보 시에도 원본 영상은 유지한다.

같은 명령에 `--by 프로젝트명 --select 파일명`을 붙이면 제공처에서 다시 확인한 한 건을 `heliodata.collect`의 단일 파일 경로로 받는다. 대량 수집이 끝날 때까지 기다리지 않는다. 대량 수집기와 단일 파일 수집기가 같은 파일명으로 동시에 전송하지 않도록 파일 잠금을 공유한다. 중복 검사, 제공처 요청 제한, FITS 검증, 카탈로그 등록은 그대로 적용한다. 파일 잠금 도입 전에 시작된 구버전 수집기가 같은 파일을 확보할 예정이면 해당 파일을 기다린다. 여러 건을 받을 때에는 아래 수집 명령을 쓴다.

단일 파일 요청에 `--progress`를 붙이면 최종 결과에 앞서 JSON 한 줄씩 진행 상황을 보낸다. `phase`는 현재 단계, `received`는 실제 임시 파일에서 확인한 바이트 수, `total`은 응답 또는 제공처에서 확인한 전체 바이트 수다. 총량이 불명확하면 백분율을 표시하지 않는다. 다운로드가 끝난 뒤에도 FITS 검증과 카탈로그 등록이 남아 있으므로 마지막 결과의 `held`를 확인한다.

## 없는 자료 수집

없는 자료는 `heliodata.collect`로 직접 받는다. `--by`에 프로젝트 이름을 적는다. `--plan`을 붙이면 목록과 수량만 확인하고 내려받지 않는다. 대량 수집이면 먼저 `--plan`으로 수량을 확인해 사용자에게 알린다.

```powershell
# JSOC 레코드 집합(DRMS 문법). 한 집합은 5000 레코드 이하이고, 더 크면 날짜나 달로 나눠 여러 개를 준다.
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.collect --by merona jsoc "hmi.M_720s[2011.10.01_12:00:00_TAI]" --segment magnetogram
# AIA 포인팅 표가 필요한 UTC 날짜만 지정한다. --plan은 로컬에 없는 일별 표의 수를 센다.
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.collect --by aisfm-next --plan aia-pointing 2026-01-09 2026-01-10
# 승인된 provider의 파일 주소
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.collect --by merona files https://spdf.gsfc.nasa.gov/pub/data/omni/low_res_omni/omni2_2019.dat
# 승인된 주소 한 건은 files --single로 파일별 잠금 아래에서 별도 수집할 수 있다. 대량 작업에는 일반 files를 사용한다.
# --plan files --single URL...은 단일 파일 요청들의 보유 수를 카탈로그에서 경로로 확인한다. 여러 주소는 조회에만 쓸 수 있다.
# 2022~2026년 SPDF 전송 때 Wind 3DP ELPD·MFI H0, STEREO-A SWEA PAD, PSP FIELDS RTN 1분,
# PSP SWEAP SPAN-E 합성 PAD L3 SF0·SPAN-I 부분 모멘트 L3 SF00, Solar Orbiter MAG RTN 1분·SWA PAS 지상 모멘트,
# SWA HIS 조성 L3 10분·EAS L3 NMPAD PSD의 CDF 내부 길이와 있는 경우 검사값을 확인한다.
# 위 열 시리즈와 STEREO-A IMPACT MAG RTN L1에 신규 전송 검사를 적용한다.
# SPDF의 STEREO-A MAG L1 2026년 v07에서 중단된 CDF 하나는 다음과 같이 복구한다.
# 내부 길이와 제품·변수 표기, 기존 바이트 전체가 일치해야 한다. 이 제품에는 내장 검사값이 없을 수 있다.
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.collect --by merona --plan files --repair-truncated https://spdf.gsfc.nasa.gov/pub/data/stereo/ahead/l1/impact/rtn/mag/2026/sta_l1_mag_rtn_20260625_v07.cdf
# Wind/SWE H1 2022~2026은 내부 길이와 필수 체크섬을 전송·복구 때 모두 확인한다.
# --plan을 생략하면 refresh가 승인된 SPDF에서 다시 받는다. 원래 바이트가 모두 같은 접두부이고 전체 체크섬이 맞아야 갱신한다.
# 한 번에 1~6개까지 지정하며 정상 파일은 다시 받지 않는다. 여러 개는 대량 수집 잠금을 따른다.
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.collect --by merona --plan files --repair-truncated https://spdf.gsfc.nasa.gov/pub/data/wind/swe/swe_h1/2023/wi_h1_swe_20230408_v01.cdf
# ADAPT v2 HMI·HMI_FDT, v3 HMI와 정규판 hmi-los·gong(.fts.gz, `_i` 지도)의 고정 Carrington 지도는 일반 전송 시에도 압축 끝, FITS 길이, 헤더, 다섯 HDU, 유한값, 반구 평균을 검사한다.
# 잘린 파일은 위와 같은 files --repair-truncated 명령으로 한 번에 한 URL만 처리한다. 해당 주소만 refresh로 일시 등록하고 --plan으로 확인한다.
# MERONA 사용자는 2026-12-27에 같은 제공처의 전송 중단 파일을 복구하는 일을 상시 승인했다. 기존 바이트 전체와 완성본의 앞부분이 같고 파일 검증을 통과할 때만 연장한다.
# 처리 직후 예외를 회수하고 새 프로세스에서 허용 범위 및 카탈로그의 크기와 SHA-256을 확인한다. 다른 제공처 추가, 임의의 교체·삭제에는 적용되지 않는다.
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.collect --by merona files --single https://spdf.gsfc.nasa.gov/pub/data/omni/low_res_omni/omni2_2019.dat
# DONKI 행성간 충격파 목록은 종료된 한 달 단위로 파일 잠금 아래 받는다.
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.collect --by merona donki-ips 2024-07
# CCMC 지구 CME 예보와 관측 도달 여부를 연도별로 보존한다. 비도달과 미결 사례를 포함한다.
# --through를 생략하면 지난해까지는 연말, 올해는 어제(UTC)까지다. 파일명은 조회 끝 날짜를 쓴다.
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.collect --by merona cme-scoreboard 2026 --through 2026-12-21
# 이름 있는 제품의 기간(목록: collect products)
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.collect --by merona product GONG-zqs --start 2019-08-18 --stop 2019-11-01
# SOAR PHI-FDT L2 R4·R5 V03 7종(blos, bmag, binc, bazi, bamb, icnt, vlos). Stokes 제외, 종료일 미포함.
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.collect --by aisfm-next --plan product PHI-FDT-V03-observables --start 2022-04-08 --stop 2026-08-16
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.collect products
```

`PHI-FDT-V03-observables`의 실제 수집에서만 병렬 성능을 시험하려면 제품 인자 뒤에 `--phi-trial-kbps 102.38`처럼 직전 3개 연결의 실측 속도(초당 1,000바이트 단위)를 넣는다. 수치는 실행할 때 측정한 값으로 바꾼다. 기본값은 3개 연결이다. 시험은 요청 범위 내 2024년 이후 미수집 파일을 6개 연결과 12개 연결에서 순서대로 최대 24개씩 받는다. 각 단계에서 24개가 모두 성공하고 처리량이 이전보다 10% 이상 높아야 해당 단계를 채택한다. 조건을 충족하지 못하면 이전 연결 수로 본 수집을 진행한다. 시험에서 받은 파일도 카탈로그에 등록한다. 이 설정은 해당 실행에만 적용되며 요청 간격과 총 전송률 상한은 유지한다. `--plan`에서는 시험 전송도 하지 않는다.

- 카탈로그에 이미 있는 파일은 내려받지 않는다. 같은 파일을 두 프로젝트가 요청해도 한 번만 받는다.
  `files`로 받는 제공처 자료는 경로가 다르면 같은 파일명도 구분한다(예를 들어 WSA6의 R5.0과 R21.5).
- 받은 파일은 `E:/raw`(카탈로그 경로 `f-raw/...`)에 rawarchive 배치 규칙대로 저장되고 카탈로그에 등록된다. 레이아웃 규칙이 없는 provider 파일은 `f-raw/archive/<host>/<provider 경로>`에 원래 이름으로 저장된다. 끝나면 `heliodata.lookup`이나 카탈로그로 찾는다.
- E:에 다 들어가지 않는 큰 요청은 `--drive F`를 `jsoc`·`files`·`product` 앞에 붙여 `F:/raw`(카탈로그 경로 `f-nrt/...`)에 받는다. 어느 드라이브에 있든 찾는 방법은 같고, 이미 있는 파일은 다시 받지 않는다.
- 대량 수집은 이 PC에서 한 번에 하나만 실행된다. 다른 대량 수집이 진행 중이면 누가 잡고 있는지 출력하고 기다린다. 오래 걸리는 수집은 10분마다 파일 사이에서 기다리는 요청에 차례를 내준 뒤 이어서 받는다. 단일 파일 경로인 `heliodata.search --select`, `heliodata.collect files --single`, `heliodata.collect donki-ips`, `heliodata.collect cme-scoreboard`는 동일 파일명에 대한 잠금과 제공처 요청 제한을 지키며 별도로 동작한다.
- [HELIODATA 연구 현황](http://localhost:3939/heliodata/)의 **요청 목록**에 `--by`로 지정한 프로젝트명과 수집 진행률이 자동으로 표시된다. `--plan`은 제외하며, 종료된 요청은 1시간 동안 볼 수 있다.
- 접속 허용 목록(`C:/codes/heliodata/approvals.toml`)에 없는 주소는 목록을 만들기 전에 종료 코드 2로 멈춘다. 이때는 provider, 주소 접두어, 받을 파일 수와 이유를 정리해 사용자에게 목록 등록을 요청한다. 이 파일은 사용자만 고친다.
- 이 PC의 모든 HELIODATA 프로세스를 합친 요청 가드(`heliodata.request_guard`)가 같은 주소를 한 시간에 20번 넘게, 한 제공처의 주소 50개 넘게를 시간마다 되풀이해, 한 제공처(JSOC 제외)에 한 시간에 3,000번 넘게 요청하면 `RequestLimitExceeded`로 거부한다. 거부는 곧바로 다시 시도하지 말고, 같은 요청을 되풀이하는 코드가 없는지 먼저 확인한다.
- 수집 방식 자체가 없는 자료(새 provider의 목록 규칙, 새 배치 규칙 등)는 `C:/codes/heliodata`의 코드를 고쳐 추가한다. 이 저장소의 `AGENTS.md`와 시험을 따른다.

## 읽기 전용과 대량 읽기

- 다른 프로젝트는 `D:/raw`, `E:/raw`, `F:/raw`와 카탈로그를 읽기 전용으로 사용한다. 산출물은 각 프로젝트의 경로에 쓴다. 시험에서도 운영 경로를 쓰기로 열지 않는다.
- 조회는 `heliodata.lookup`을 사용한다. 추가 조회가 필요하면 운영 카탈로그 `E:/raw/manifests/raw-catalog.sqlite3`를 `mode=ro`로 열어 `SELECT`만 실행한다. 원본 폴더를 직접 훑지 않는다.
- 한 번에 100 MB를 초과하거나 파일 100개를 초과해 읽으면 대량 읽기다. 대량 읽기는 `heliodata.bulk_read`의 드라이브 잠금을 잡고 실행한다. 드라이브마다 모든 프로젝트를 합쳐 한 번에 하나만 실행되고, 다른 읽기가 진행 중이면 누가 잡고 있는지 출력하고 기다린다. 50 MB/s 이하로 읽는다.

  ```powershell
  uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.bulk_read --by merona D: -- python scripts/scan.py
  uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.bulk_read status
  ```

  heliodata를 import하는 Python 프로세스에서는 `with heliodata.bulk_read.bulk_read("D:", by="merona") as pace:` 블록 안에서 읽고, 읽은 바이트 수를 `pace(n)`에 넘기면 50 MB/s 이하로 맞춰진다.
- D:에서는 동시에 여는 파일을 4개 이하로 두고 무작위 읽기를 몰아서 하지 않는다. F:는 NRT 수집기가 계속 쓰는 드라이브이므로 다른 프로젝트는 읽기만 한다.

드라이브 역할과 검증 기록은 [안정화 기록](STABILITY.md)에 있다.
