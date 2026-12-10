# HELIODATA 안정화 완료 기준

사용자 지시(2026-12-10): 다른 프로젝트의 자료 받기와 조회는 HELIODATA 안정화 뒤에 한다. 아래 네 가지가 모두 확인되면 안정화 완료이며, 그때 IDEA 주 세션에 알린다. 확인 결과(숫자, 명령, 시각)는 이 파일 끝의 "확인 기록"에 남긴다.

## (a) 드라이브 역할

| 드라이브 | 장치 | 두는 것 | 두지 않는 것 |
|---|---|---|---|
| D: | WD My Passport 4 TB, USB 하드디스크 | `D:/raw` 아래 과학 원본(`sci/`), 시계열(`series/`), 묶음 원본(`archive/`), 색인(`index/`), 수집 상태(`manifests/`: NRT 큐·상태 DB, 수신 영수증) | NRT 원본과 지도(F:로), 다른 프로젝트 요청 자료(E:로), 카탈로그 DB(E:로) |
| E: | Samsung T7 2 TB, SSD | `E:/raw`: 다른 프로젝트 요청 자료(카탈로그 경로 `f-raw/...`; AISFM Next SDO 세트, MERONA 시계열, Zenodo 묶음 등), 카탈로그 DB `E:/raw/manifests/raw-catalog.sqlite3` | raw 밖의 폴더 |
| F: | Samsung T7 2 TB, SSD | `F:/raw`: NRT 원본(`nrt/`)과 지도(`map/`), 카탈로그 경로 `f-nrt/...`. 새 NRT는 모두 여기로 | raw 밖의 폴더 |

각 드라이브의 최상위에는 `raw` 하나만 둔다. `D:/raw/f-raw`는 E:/raw, `D:/raw/f-nrt`는 F:/raw로 가는 junction이며, 카탈로그 경로는 모두 `D:/raw` 기준이다.

## (b) 카탈로그와 디스크

- 전수 대조: 세 드라이브의 raw 아래 모든 파일을 한 번 걸어, 카탈로그 행과 경로·크기·수정 시각이 모두 같다(디스크에만 있는 파일 0, 카탈로그에만 있는 행 0). 기준은 크기와 수정 시각이다.
- 중복 0: 같은 원본이 두 경로에 없다. 판정은 파일 이름 기준(JSOC는 DRMS 레코드 `series:recnum:segment`, 대소문자 무시)이며, 의심 쌍은 SHA-256으로 확인한다. 남는 것이 다른 판(release, version)이면 중복이 아니다.
- 고아 0: `.part`·`.tmp` 같은 미완성 파일, 비어 있는 폴더, 가리키는 곳이 없는 junction이 없다.
- 무결성: `PRAGMA integrity_check`가 `ok`.
- SHA-256 전수 계산은 안정화 조건이 아니다(약 4.6 TB, 며칠). 안정화 뒤 배경 우선순위로 채우며, 그동안 `heliodata.lookup`이 없는 값을 그때 계산해 돌려준다.

## (c) 다른 프로젝트가 자료를 읽는 방법

- 정식 방법은 하나다: `heliodata.lookup`(`scene`, `nearest`, `ephemeris`; 경로·크기·SHA-256·DRMS_ID·관측 시각 반환). 그 밖의 조회는 카탈로그를 `mode=ro`로 여는 SELECT만 허용한다. 폴더를 직접 훑지 않는다.
- 쓰기 금지: 다른 프로젝트는 `D:/raw`, `E:/raw`, `F:/raw`와 카탈로그에 쓰지 않는다(시험도 운영 경로를 쓰기로 열지 않는다).
- I/O 규칙: 드라이브마다 대량 읽기(한 번에 100 MB 넘게, 또는 파일 100개 넘게)는 모든 프로젝트를 합쳐 한 세션, 50 MB/s 이하. D:(하드디스크)는 동시에 여는 파일을 4개 이하로 하고 무작위 읽기를 몰아서 하지 않는다. F:는 NRT가 늘 쓰므로 읽기만 하고 대량 읽기는 50 MB/s 이하. 대량 읽기는 시작 전에 HELIODATA 주 세션에 알린다.

## (d) 진행 중 이동·교체 종료

- 끝남(2026-12-10, 확인 기록 참조): D:의 옛 NRT·지도(`D:/raw/nrt`, `D:/raw/map`)를 F:/raw로 옮기고, `F:/hot`을 없앤다.
- D:의 JSOC 파일 헤더를 M=1 값으로 교체하는 일을 끝내거나, 하지 않기로 결정해 기록한다.
- 위의 정리 중 사용자 승인이 필요한 삭제(TS05 2026 HTML 파일, E: 중복 51개 등)가 처리됐다.

## (e) NRT 수집

안정화 동안 NRT 수집을 멈췄다(사용자 지시 2026-12-10). 기준은 "재개 뒤 정상 동작 확인": 예약 작업 9개가 Running이고, 다음 정각 보고에서 점검 문제가 없으며, 멈춘 구간을 메워 받았다.

- 멈춤: 2026-12-10 09:07:47 KST. 대상: 예약 작업 `HELIODATA NRT 1`~`8`과 `HELIODATA NRT status report`(Disabled), 그 감독·`heliodata.nrt_products` 프로세스. `HELIODATA Raw Catalog`(변경 감시)는 계속 돈다.
- 재개: `Get-ScheduledTask | ? TaskName -match '^HELIODATA (NRT \d|NRT status report)' | % { Enable-ScheduledTask -TaskName $_.TaskName; Start-ScheduledTask -TaskName $_.TaskName }`. 수집기는 시작 기간을 다시 목록에 올려 멈춘 구간을 스스로 메운다.
- 메울 수 있는지(제공처 보관 기간): JSOC NRT(HMI·AIA synoptic NRT·HMI NRT 지도)는 수 주, STEREO 비콘·GONG·ADAPT·SOAR PHI LL는 보관 폴더로 계속 남는다. 가장 짧은 것은 SIDC EUI-FSI의 lastWeek 피드(7일)다. 멈춤이 7일을 넘지 않으면 잃는 자료는 없다.

## 확인 기록

(안정화 단계를 마칠 때마다 날짜, 명령, 결과 수치를 적는다.)

- 2026-12-10 헤더 교체 코드 검증(`scripts/reheader_jsoc.py verify`): D: 표본 12개(hmi.M_720s·B_720s·mrdailysynframe, aia.lev1_euv_12s 171·304, mdi.fd_M_96m_lev182)마다 SUMS 원파일을 받아 (a) SUMS 파일에서 다시 만든 파일과 (b) 보유 파일에서 다시 만든 파일이 바이트까지 같고, 보유 파일의 데이터 블록이 SUMS와 같으며, 모든 M=1 숫자 키워드가 헤더 값과 같음(FITS 카드 20자 한계로 17번째 자리만 다른 INVSVDTL 제외)을 확인. AIA는 SUMS 헤더를 HTTP Range로 읽어 쓰고, HMI·MDI는 이전에 쓴 키워드 카드를 걷어낸 뒤 다시 쓴다.
- 2026-12-10 헤더 교체 실행 시험(`run`): D: 표본 100개의 H: 사본에서 98개 교체, 2개(MDI) 이미 같음. 100개 모두 길이·데이터 블록 불변, FITS 검사 통과. 사본 100개 56초(4병렬).
- 2026-12-10 E: 카탈로그 채우기: 관측 104,264개 모두 SHA-256, 103,789개 관측 시각. 시각이 없는 475개는 모두 원래 관측 시각이 없는 종류다: HMI synoptic 지도 432개(Carrington 회전 산출물, 조회 기준은 회전 번호), GOES XRS·SGPS·MAG 일별 netCDF 35개(파일 안에 시각 열이 있는 시계열, 조회 기준은 날짜), STEREO EUVI 보정 파일 8개(관측이 아닌 보정 자료). 읽기 실패였던 253개는 파서를 고쳐(2e7b07f: JSOC T_OBS→T_REC, 큐브, 주 HDU 키, LASCO DATE-OBS+TIME-OBS, 비표준 카드 허용) 채웠고, 키워드 없이 저장돼 있던 HMI·MDI 44개는 M=1 헤더를 써 넣어(0a49e0b) 채웠다. 목록: `H:/heliodata/enrich-20261210/missing-times-E.json`.
- 2026-12-10 NRT·지도 D:→F: 이동(`scripts/move_nrt_to_f.py`, 49c31d1까지 Git에 있음): 148,157개(run 1과 run 2), 13:54 KST에 끝났다. D:/raw/nrt·map에 남은 파일 0, 충돌 0. 카탈로그 감시가 첫 실행 동안(09:03–10:56) 멈춰 있어 옛 경로 행 11,076개(98.9 GB)가 남았는데, 15:37에 감시가 폴더를 다시 걸으며 옛 행을 지우고 F: 파일을 `f-nrt/` 행으로 새로 등록했다(SHA-256 없음). `scripts/repath_moved_nrt.py --apply`(49c31d1까지 Git에 있음)로 이동 기록(`moved.tsv`)의 SHA-256을 채웠다. F: 헤더 교체로 바뀐 HMI NRT 8,156개는 교체 기록의 교체 전 값이 이동 값과 같음을 확인하고 교체 후 값을 썼다. 결과: 147,769개 채움, 387개 이미 같음, 1개(`map/hmi/polar_db/records.json`)는 카탈로그 대상이 아님. 채우기 전 301개를 F:에서 다시 계산해 모두 일치. 그 뒤 `f-nrt/map` 77,269행 중 77,233개, `f-nrt/nrt` 72,126행 중 71,675개에 SHA-256이 있고, `nrt/`·`map/` 행은 0개다.
- 2026-12-10 F:/hot 대조: 파일 515개 = 이동 기록 4개(`H:/heliodata/move-nrt-to-f-20261210/hot-move-20261209/`로 보관) + F:/raw에 SHA-256이 같은 사본이 있는 511개. D:/raw/nrt(빈 폴더 1,638개)·D:/raw/map(빈 폴더 12,363개)과 함께 사용자 승인을 받아 지웠다(15:48 KST; 지우기 전 F:/hot 515개 3,923,745,203 B, 보관한 `copied.tsv`의 SHA-256이 원본과 같음). 지운 뒤 세 폴더 없음, F: 최상위는 `raw`뿐.
