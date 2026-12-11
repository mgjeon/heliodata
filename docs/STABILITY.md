# HELIODATA 안정화 완료 기준

다른 프로젝트의 자료 이용 여부는 저장소와 조회 통로의 상태로 판단한다. 사용자 지시(2026-12-11)에 따라 NRT 수집과 중단 구간 보충은 독립적으로 점검한다. 확인 결과(숫자, 명령, 시각)는 이 파일 끝의 "확인 기록"에 남긴다.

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

조회와 수집 요청 절차, 읽기 전용 원칙, 대량 읽기 제한은 [HELIODATA 사용법](USAGE.md)에 있다.

## (d) 진행 중 이동·교체 종료

- 끝남(2026-12-10, 확인 기록 참조): D:의 옛 NRT·지도(`D:/raw/nrt`, `D:/raw/map`)를 F:/raw로 옮기고, `F:/hot`을 없앤다.
- 끝남(2026-12-11, 확인 기록 참조): D:의 JSOC 파일 헤더를 M=1 값으로 교체했다. 일괄 처리에서 남은 3개도 데이터 블록과 파일 크기를 유지해 반영했다.
- 위의 정리 중 사용자 승인이 필요한 삭제(TS05 2026 HTML 파일, E: 중복 51개 등)가 처리됐다.

## (e) NRT 수집

안정화 동안 NRT 수집을 멈췄다(사용자 지시 2026-12-10). 재개 뒤에는 수집 예약 작업 8개가 Running이고, 별도 정각 보고 작업이 성공해 점검 문제를 보고하지 않으며, 멈춘 구간을 메워 받았는지 확인한다.

- 멈춤: 2026-12-10 09:07:47 KST. 대상: 예약 작업 `HELIODATA NRT 1`~`8`과 `HELIODATA NRT status report`(Disabled), 그 감독·`heliodata.nrt_products` 프로세스. `HELIODATA Raw Catalog`(변경 감시)는 계속 돈다.
- 재개: `Get-ScheduledTask | ? TaskName -match '^HELIODATA (NRT \d|NRT status report)' | % { Enable-ScheduledTask -TaskName $_.TaskName; Start-ScheduledTask -TaskName $_.TaskName }`. 수집기는 시작 기간을 다시 목록에 올려 멈춘 구간을 스스로 메운다.
- 실시간 확인: Paseo 터미널에서 `uv run --locked --no-sync python scripts/nrt_status_report.py --watch`를 실행한다. 정각 보고에 쓰는 큐와 상태 파일을 30초마다 읽어 표를 갱신하고, `--interval`로 초 단위 간격을 바꿀 수 있다. 화면은 로컬 프로그램에서 갱신하며, `Ctrl+C`로 종료한다.
- 메울 수 있는지(제공처 보관 기간): JSOC NRT(HMI·AIA synoptic NRT·HMI NRT 지도)는 수 주, STEREO 비콘·GONG·ADAPT·SOAR PHI LL는 보관 폴더로 계속 남는다. 가장 짧은 것은 SIDC EUI-FSI의 lastWeek 피드(7일)다. 멈춤이 7일을 넘지 않으면 잃는 자료는 없다.

## 수집 네트워크 대체 경로

- NordVPN의 **선택한 앱에 대해 VPN 사용** 목록에 `H:/heliodata/vpn-route/heliodata-vpn.exe`를 넣는다. 평소 수집 프로세스는 기존 경로 A를 쓰고, 별도 실행 파일 B는 대체 접속의 TCP 연결만 연다.
- `uv run --locked --no-sync python scripts/vpn_route_setup.py --enable`은 같은 승인 제공처에 TLS 연결을 열어 A가 일반 인터페이스, B가 NordVPN 인터페이스를 사용하는지 확인한 뒤 대체 경로를 켠다. 수집 프로세스는 새 코드를 시작한 뒤 적용한다. `H:/heliodata/vpn-route/enabled` 표시 파일을 없애면 다음 요청부터 대체 경로를 사용하지 않는다.
- 목록과 파일 전송 중 연결 끊김·타임아웃·TLS 연결 종료가 발생하면 B로 한 번 시도한다. HTTP 오류, 인증서 검증 오류, 승인 거부, 로컬 요청 한도에는 기존 규칙을 적용한다. B에서도 호출 프로세스가 제공처를 검증하고 같은 요청 장부와 NRT 대역폭 예산을 사용한다.

## 확인 기록

(안정화 단계를 마칠 때마다 날짜, 명령, 결과 수치를 적는다.)

- 2026-12-10 헤더 교체 코드 검증(`scripts/reheader_jsoc.py verify`): D: 표본 12개(hmi.M_720s·B_720s·mrdailysynframe, aia.lev1_euv_12s 171·304, mdi.fd_M_96m_lev182)마다 SUMS 원파일을 받아 (a) SUMS 파일에서 다시 만든 파일과 (b) 보유 파일에서 다시 만든 파일이 바이트까지 같고, 보유 파일의 데이터 블록이 SUMS와 같으며, 모든 M=1 숫자 키워드가 헤더 값과 같음(FITS 카드 20자 한계로 17번째 자리만 다른 INVSVDTL 제외)을 확인. AIA는 SUMS 헤더를 HTTP Range로 읽어 쓰고, HMI·MDI는 이전에 쓴 키워드 카드를 걷어낸 뒤 다시 쓴다.
- 2026-12-10 헤더 교체 실행 시험(`run`): D: 표본 100개의 H: 사본에서 98개 교체, 2개(MDI) 이미 같음. 100개 모두 길이·데이터 블록 불변, FITS 검사 통과. 사본 100개 56초(4병렬).
- 2026-12-10 E: 카탈로그 채우기: 관측 104,264개 모두 SHA-256, 103,789개 관측 시각. 시각이 없는 475개는 모두 원래 관측 시각이 없는 종류다: HMI synoptic 지도 432개(Carrington 회전 산출물, 조회 기준은 회전 번호), GOES XRS·SGPS·MAG 일별 netCDF 35개(파일 안에 시각 열이 있는 시계열, 조회 기준은 날짜), STEREO EUVI 보정 파일 8개(관측이 아닌 보정 자료). 읽기 실패였던 253개는 파서를 고쳐(2e7b07f: JSOC T_OBS→T_REC, 큐브, 주 HDU 키, LASCO DATE-OBS+TIME-OBS, 비표준 카드 허용) 채웠고, 키워드 없이 저장돼 있던 HMI·MDI 44개는 M=1 헤더를 써 넣어(0a49e0b) 채웠다. 목록: `H:/heliodata/enrich-20261210/missing-times-E.json`.
- 2026-12-10 NRT·지도 D:→F: 이동(`scripts/move_nrt_to_f.py`, 49c31d1까지 Git에 있음): 148,157개(run 1과 run 2), 13:54 KST에 끝났다. D:/raw/nrt·map에 남은 파일 0, 충돌 0. 카탈로그 감시가 첫 실행 동안(09:03–10:56) 멈춰 있어 옛 경로 행 11,076개(98.9 GB)가 남았는데, 15:37에 감시가 폴더를 다시 걸으며 옛 행을 지우고 F: 파일을 `f-nrt/` 행으로 새로 등록했다(SHA-256 없음). `scripts/repath_moved_nrt.py --apply`(49c31d1까지 Git에 있음)로 이동 기록(`moved.tsv`)의 SHA-256을 채웠다. F: 헤더 교체로 바뀐 HMI NRT 8,156개는 교체 기록의 교체 전 값이 이동 값과 같음을 확인하고 교체 후 값을 썼다. 결과: 147,769개 채움, 387개 이미 같음, 1개(`map/hmi/polar_db/records.json`)는 카탈로그 대상이 아님. 채우기 전 301개를 F:에서 다시 계산해 모두 일치. 그 뒤 `f-nrt/map` 77,269행 중 77,233개, `f-nrt/nrt` 72,126행 중 71,675개에 SHA-256이 있고, `nrt/`·`map/` 행은 0개다.
- 2026-12-10 F:/hot 대조: 파일 515개 = 이동 기록 4개(`H:/heliodata/move-nrt-to-f-20261210/hot-move-20261209/`로 보관) + F:/raw에 SHA-256이 같은 사본이 있는 511개. D:/raw/nrt(빈 폴더 1,638개)·D:/raw/map(빈 폴더 12,363개)과 함께 사용자 승인을 받아 지웠다(15:48 KST; 지우기 전 F:/hot 515개 3,923,745,203 B, 보관한 `copied.tsv`의 SHA-256이 원본과 같음). 지운 뒤 세 폴더 없음, F: 최상위는 `raw`뿐.
- 2026-12-11 D: 헤더 교체 종료: 일괄 처리 로그 `H:/heliodata/reheader-D-20261210/done.tsv`의 대상 53,573개 중 53,446개를 교체했고 124개는 이미 일치했다. 남은 AIA 1개와 HMI 2개는 09:32 KST에 반영했다. HMI는 빈 FITS 카드를 넣어 데이터 오프셋을 유지했다. 세 파일에서 FITS 검사, 동일한 크기·데이터 블록, 반영 후 SHA-256을 확인했다. 기존 파일 사본과 전후 해시는 `H:/heliodata/stability-audit-20261211/headers-applied.jsonl`에 기록했다.
- 2026-12-11 09:32:56 KST E: 운영 카탈로그를 읽기 전용으로 열어 실행한 `PRAGMA integrity_check`는 `ok`였다. 원문 로그는 `H:/heliodata/stability-audit-20261211/integrity.log`에 있다.
- 2026-12-11 09:39 KST E:의 GONG `2019/09/05` 미완성 `.part` 3개를 사용자 승인 후 삭제했다. 삭제 전 3개 모두 0바이트였고 SHA-256은 빈 파일의 값과 일치했다. 삭제 후 경로 0개·카탈로그 행 0개를 확인했다. 경로별 기록은 `H:/heliodata/stability-audit-20261211/empty-parts-cleaned.jsonl`에 있다.
- 2026-12-11 09:46 KST D:의 TS05 ZIP 17개를 `ZipFile.testzip()`으로 점검했다. 정상 12개, CRC·압축 풀기 오류 3개(2015–2017년), ZIP 구조 오류 2개(2024년 제공처의 잘린 응답, 2026년 HTML)였다. 2024년 제공처 확인 사본은 보유 파일과 SHA-256이 같았다. 파일별 검사와 오류 파일의 SHA-256은 `H:/heliodata/stability-audit-20261211/ts05-validation.json`에 기록했다.
- 2026-12-11 09:47 KST 승인된 TS05 제공처에서 2015–2017년을 다시 확인했다. 2015년은 CRC 오류, 2016·2017년은 DEFLATE 오류로 유효한 교체본을 확보하지 못했다. 수집기의 ZIP 검증에서 DEFLATE 오류도 파일별 실패로 처리하도록 고쳤다. 보유 파일 6개로 별도 경로에서 수집 과정을 재현해 손상본 5개를 건너뛰고 정상본 1개를 저장했다. 전체 시험은 432개 통과, 1개 건너뜀. 재확인 로그와 재현 기록은 `H:/heliodata/stability-audit-20261211/`에 있다.
- 2026-12-11 09:51 KST 수정한 수집기로 TS05 제공처의 2024·2026년 응답을 별도 경로에서 검증했다. 두 응답 모두 ZIP 검사에 실패했고 저장된 파일은 0개였다. 로그는 `H:/heliodata/stability-audit-20261211/ts05-live-cycle.json`에 있다.
- 2026-12-11 09:29–09:57 KST 카탈로그 654,812행을 기준으로 D: 748,978개, E: 122,195개, F: 149,396개 파일의 경로·크기·수정 시각을 대조했다. 스냅샷 뒤 바뀐 D: 헤더 3개와 E: 임시 파일 3개는 현재 카탈로그와 다시 일치함을 확인했다. D: 연결 경로 2개가 유효했다. 카탈로그 범위 밖에서는 D:의 보존 EUI FITS 19,408개, MDI TAR 1개, E:의 이전 중복 FITS 51개, 운영 영수증과 상태 파일을 확인했다. D:의 빈 폴더 1,460개와 0바이트 `.part` 1개도 기록했다. 전수 대조 로그와 검토 목록은 `H:/heliodata/stability-audit-20261211/`에 있다.
- 2026-12-11 10:02–10:06 KST 이전 중 따로 보관한 E: HMI 51개(707,538,240 B)가 정식 보관본과 각각 SHA-256이 같았다. E:·F:의 동일 JSOC 식별자 HMI 지도 421쌍은 FITS 데이터 블록의 SHA-256이 모두 일치했고 전체 파일의 SHA-256은 달랐다. E: 쪽 402개는 자료 세트가 참조 중이다. E: 관측 104,264개와 F: 관측 149,395개의 SHA-256이 모두 카탈로그에 있음을 확인했다.
- 2026-12-11 10:14 KST 12월 9일 보존 결정(`c298159`)에 따른 D: EUI L2 V00 FITS 19,408개와 SOHO/MDI 연속광 TAR 묶음 1개를 기존 위치에서 카탈로그에 등록했다. EUI 19,408개는 전수 대조 기록과 크기·수정 시각이 일치했고 모두 관측 시각을 등록했다. 실제 `heliodata.lookup.nearest()`로 EUI 표본의 V00 및 밀리초 단위 관측 시각을 확인했다. 운영 카탈로그는 674,218행이다. 카탈로그 감시를 재시작해 새 프로세스가 D·E·F를 감시하는 것을 확인했다. 전체 시험은 434개 통과, 1개 건너뜀이다.
- 2026-12-11 10:15–10:17 KST 카탈로그 이름·DRMS 중복 후보와 보존 EUI 이름 겹침을 확인했다. 전체 파일 SHA-256이 같은 3,850쌍을 확인했다. 모델 입력에 포함된 GONG 파일 1쌍은 맥락 검토가 필요하다. 나머지 3,849쌍과 E: 이전 중복본 51개에 대해 보관본을 지목한 정리 후보 3,900개(14,552,662,852 B)를 만들었다. 승인 대상 경로·보관 경로·해시는 `H:/heliodata/stability-audit-20261211/proposed-original-cleanup.tsv`에 있다. 이름·해시 검증에서 읽기 실패는 0건이었다.
- 2026-12-11 10:18:46 KST 보존 자료 등록과 감시 재시작 후 운영 카탈로그 674,218행에 대해 `PRAGMA integrity_check`를 다시 실행해 `ok`를 확인했다. 로그는 `H:/heliodata/stability-audit-20261211/integrity-after-registration.log`에 있다.
- 2026-12-11 10:41 KST 사용자 승인에 따라 D: 빈 폴더 1,460개와 EUVI 임시 파일 1개를 삭제했다. 폴더는 삭제 전에 모두 비어 있었고 임시 파일은 0바이트였으며 SHA-256은 빈 파일의 값과 일치했다. 삭제 대상 1,461개가 모두 사라졌음을 확인했다. 경로별 기록은 `H:/heliodata/stability-audit-20261211/d-approved-orphans-deleted.jsonl`에 있다.
- 2026-12-11 10:42 KST 사용자 지시에 따라 에이전트가 승인 또는 위임받은 범위를 `approvals.toml`에 직접 등록할 수 있도록 `AGENTS.md`를 수정했다. 중복 원본 3,900개와 TS05 손상본 5개의 정확한 경로를 등록했다.
- 2026-12-11 11:09 KST 사용자가 승인한 중복 원본 3,900개와 TS05 손상본 5개(총 14,564,681,872 B)를 삭제했다. 삭제 전 중복본·보관본·손상본 7,805개 전부의 크기와 SHA-256을 대조했다. 삭제 직후 승인 경로가 모두 사라졌고 보관본의 파일 식별자·크기·수정 시각이 유지됐음을 확인했다. 삭제 전 검증과 경로별 작업 기록은 `H:/heliodata/stability-audit-20261211/original-cleanup-verified.json` 및 `original-cleanup-deleted.jsonl`에 있다.
- 2026-12-11 11:11 KST 삭제 후 운영 카탈로그는 670,364행이었다. 삭제 경로에 대응하는 남은 행은 0개였고 `PRAGMA integrity_check`는 `ok`였다. 로그는 `H:/heliodata/stability-audit-20261211/integrity-after-original-cleanup.json`에 있다.
- 2026-12-11 11:14 KST 보관본 3,900개(14,552,662,852 B)의 SHA-256을 삭제 후에 다시 계산해 모두 일치함을 확인했다. 보관본의 크기·수정 시각과 카탈로그도 일치했다. 정리 후 비어 있던 폴더 1,390개(D: 1,334개, E: 56개)를 비재귀 방식으로 확인해 제거했다. 기록은 `H:/heliodata/stability-audit-20261211/original-cleanup-postflight.json` 및 `cleanup-resulting-empty-dirs.jsonl`에 있다.
- 2026-12-11 11:15 KST NRT 예약 작업 8개와 상태 보고 작업을 활성화·시작했고 모두 Running 상태를 확인했다. 다음 정각 보고는 12:00 KST다. 중단 구간 보충과 정각 보고 검증은 진행 중이다.
- 2026-12-11 11:24 KST EUVI 목록 처리 중 완료된 파일의 큐 항목이 같은 목록 읽기에서 다시 열리는 경쟁 상태를 수정했다. 재다운로드는 `heliodata.approvals`가 차단했고, 운영 EUVI 수집기만 재시작했다. 11:25 KST에 해당 두 항목이 재요청 없이 완료 상태로 돌아왔고 중단 구간 EUVI 75개가 모두 완료됐다. 전체 시험 435개 통과, 1개 건너뜀이다.
- 2026-12-11 12:00 KST 정각 보고 예약 작업은 종료 코드 0으로 보고서를 생성했다. 수집기 8개는 실행 중이었고, 제품 19개 중 18개가 재개 이후 제공처 목록을 확인했다. 중단 구간은 완료 218개, 대기 453개, 실패 후 재시도 18개였다. PHI는 SOAR 점검 페이지 전환과 MPS SSL 연결 종료로 목록을 확인하지 못했다. 보고서에는 EUI·ADAPT의 자료 지연과 PHI·ADAPT의 오류가 남아 있어 안정화 완료 조건은 아직 충족하지 못했다. 보고서: `D:/raw/manifests/phomap/nrt/manifests/operations/status-reports/202612/20261211T0300Z.md`.
- 2026-12-11 12:03 KST ADAPT가 여러 날짜를 확인할 때 존재하지 않는 연도 폴더의 404 응답을 반복 요청해 URL당 시간 제한에 걸리는 원인을 확인했다. 기존 목록 캐시의 10분 유효 시간 동안 404도 빈 목록으로 보관하도록 수정했다. 다른 오류는 기존 재시도 규칙을 따른다. 전체 시험 436개 통과, 1개 건너뜀이다.
- 2026-12-11 12:16–12:17 KST 기존 URL 요청 제한이 풀린 뒤 운영 ADAPT 수집기를 다시 시작했다. 3일치 목록(제품별 큐 행 9개)이 모두 오류 없이 갱신됐고, 장부에서 주소 6개를 각각 한 번 요청했음을 확인했다. 자료 전송 중 일부 연결 종료는 기존 큐에서 재시도 중이다. 검증 기록: `H:/heliodata/stability-audit-20261211/adapt-cache-fix-observed.json`.
- 2026-12-11 12:22 KST 중단 구간은 완료 293개, 대기 380개, 실패 후 재시도 17개였다. PHI 수집기가 요청 한도 만료 뒤 다시 접속했으나 12:21 KST MPS는 SSL 연결을 종료했고 12:22 KST SOAR는 점검 페이지로 전환했다. 수집기 8개는 실행 중이며, 보충과 제공처 점검은 기존 예약 작업이 이어서 수행한다. 안정화 완료 통보는 보류했다.
- 2026-12-11 13:06 KST 운영 카탈로그에서 UTC 2010-06-30 23:59:34.277에 관측한 HMI 자료가 `2010/07/01` 폴더 날짜로 등록돼 ±1초 조회에서 빠지는 사례를 수정했다. 카탈로그의 관측 시각을 먼저 사용하고, 시각이 없는 파일은 인접 날짜 폴더까지 헤더를 확인한다. UTC와 KST 시각으로 각각 같은 레코드가 조회됐고, 운영 표본의 `nearest`, `ephemeris`, `scene`이 반환한 파일을 모두 읽었다. E: WSA-ENLIL 모델 입력과 F: GONG 지도에 보관된 동일 GONG 파일 1쌍은 남아 있다.
- 2026-12-11 운영 검증에서 저장소 밖인 `C:/codes`를 작업 디렉터리로 두고 `uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.lookup nearest`를 실행해 같은 자정 경계 레코드를 확인했다. 전체 시험 437개 통과, 1개 건너뜀이다.
- 2026-12-11 15:39–15:43 KST 수집 대체 경로를 활성화했다. 동일 제공처 TLS 검사에서 A는 이더넷, B는 NordLynx로 확인됐다. A의 연결 종료를 재현한 후 B를 통해 승인된 GONG 주소에서 HTTP 200을 받았고, 연속 두 번의 대체 TLS 연결도 검증했다. NRT 수집기 8개를 기존 감독 프로세스로 다시 시작해 예약 작업 Running을 확인했다. 15:40 KST PHI의 MPS 목록 조회가 성공해 보유 항목 70개를 확인했다. 전체 시험 445개 통과, 1개 건너뜀이다.
