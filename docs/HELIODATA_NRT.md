# HELIODATA NRT 워크스페이스 설계

작성 2026-12-08. 상태: 설계만 있음. 워크스페이스, 에이전트, 예약 작업은 아직 만들거나 바꾸지 않았다.

## 1. 목적

PHOMAP NRT 워크스페이스의 에이전트 `aa8ffbaa-93b6-4724-8b2e-0f47cf77ead9`가 하던 NRT 수집 운영 업무를 heliodata 프로젝트 아래 새 Paseo 워크스페이스 `HELIODATA NRT`로 옮긴다. NRT로 받는 자료(SDO, STEREO-A, Solar Orbiter, ADAPT, GONG·HMI 지도)는 모두 heliodata의 수집 대상이므로, 최종적으로는 수집 코드와 실행도 heliodata가 맡는다.

## 2. 넘겨받는 업무

- 매시 정각(KST) NRT 상태 보고. 보고는 담당 에이전트의 대화에 남는다.
- NRT 운영 대화: 사용자 질문 응답, 수집 상태 확인, 운영 변경의 실행과 조율.
- 장애 대응: 점검 문제가 이어지면 원인을 조사하고 조치한다.

## 3. 현재 구성 (2026-12-08 12:40–12:55 KST 확인)

Paseo

- phomap 프로젝트 `prj_b071f335df2c2975`의 워크스페이스 `PHOMAP NRT` `wks_c525dbc7dba7e539`(local, `C:\codes\phomap`).
- 에이전트 `aa8ffbaa…`: Codex `gpt-6.2-sol`, thinking low, full-access. 보고 예약의 한 실행(12-02)으로 생겼고 사용자 대화용으로 남았다.
- 매시 보고는 `aa8ffbaa`의 heartbeat `c076aa33`(`0 * * * *`, Asia/Seoul)이 한다. 원래 보고하던 예약 `6c44c104` "PHOMAP NRT 매시 보고"(매번 새 에이전트, 197회 실행)는 12-08 10:10 KST부터 일시 중지 상태다.
- heartbeat는 그것을 만든 에이전트만 지울 수 있다.

수집 실행 (Windows 예약 작업)

- `\PHOMAP NRT 1 PHI-FDT`, `2 EUI-FSI`, `3 STEREO-A EUVI`, `4 SDO HMI`, `5 SDO AIA`, `6 HMI maps`, `7 GONG maps`, `8 ADAPT maps`. 각 작업은 감독자 `scripts\keep-nrt-running.ps1`를 통해 `C:\codes\phomap\.venv\Scripts\python.exe -m phomap.nrt_products <서비스> --root D:/raw/manifests/phomap/nrt --watch --interval 300`을 계속 띄운다.
- `\PHOMAP NRT status report`: 매 정각 status 단계(120초 제한)가 성공하면 html 단계(300초 제한)를 돌린다. 결과는 `D:\raw\manifests\phomap\nrt\manifests\operations\status-reports\<YYYYMM>\`.
- 함께 도는 작업: `\PHOMAP Raw Catalog`(보유 카탈로그 `D:\raw\manifests\raw-catalog.sqlite3` 동기화), `\PHOMAP Site`(포트 8791, NRT 자료를 읽기만 함).
- JSOC 요청만 VPN TAP 어댑터(`JSOC-NordVPN-TAP`)로 나간다. JSOC 요청 장부(`jsoc_guard`)는 phomap, merona, aisfm-*, sswm이 함께 쓴다.

코드와 문서

- 운영 문서: phomap `docs/NRT_COLLECTION.md`, `NRT_MONITOR.md`, `NRT_HOURLY_CHAT_REPORT.md`, `NRT_CUTOVER.md`, `SESSION_COORDINATION.md`.
- 실제 수집 경로는 약 37개 모듈이다. `jsoc.py`의 비공개 함수, 서로 얽힌 `observation_store`·`nrt_archive`·`archive`·`storage`, MERONA `rawarchive.layout` 경로 규칙에 묶여 있다.
- 반대 방향 의존도 있다. MERONA EUV 뷰어가 phomap 수집 함수(`aia_nrt.discover_hour`, `stereo_catalog.discover_euvi`, `ObservationStore`)를 부른다.

## 4. 목표 구성

- Paseo: heliodata 프로젝트 `prj_48f360763f0799f5` 아래 워크스페이스 `HELIODATA NRT`(local, `C:\codes\heliodata`). 상주 에이전트 하나가 2절 업무를 모두 맡는다.
- 매시 보고: 상주 에이전트의 heartbeat가 같은 대화로 보고한다. 제목은 `HELIODATA NRT · YYYY-MM-DD HH:00 UTC (HH:00 KST)`.
- 수집 실행(2단계 뒤): `\HELIODATA NRT n …` 예약 작업이 heliodata 코드와 환경으로 돈다. 데이터 경로는 그대로 둔다.
- PHOMAP과 MERONA는 NRT 자료의 소비자로 남는다.

## 5. 단계

### 1단계: 운영 인수 (수집기와 코드는 그대로)

1. 워크스페이스 생성: `create_workspace(isolation=local, path=C:\codes\heliodata, projectId=prj_48f360763f0799f5, title="HELIODATA NRT")`.
2. 상주 에이전트 생성: 프로필 `codex-worker`(codex/gpt-6.2-sol, full-access, medium), 제목 `HELIODATA NRT`. 매시 보고마다 이 설계 대화로 알림이 오지 않게 완료 알림을 끈다. 에이전트는 이 설계 대화의 하위 에이전트로 생기므로, 필요하면 사용자가 UI에서 분리한다.
3. 인수 기록: 상주 에이전트가 `aa8ffbaa`에게 진행 중인 일과 미결 사항을 받아 heliodata `docs/`에 남긴다. 지금 알려진 미결 사항:
   - AISFM 산출물 두 경로의 삭제가 승인됐으나 실행되지 않았다: `F:\phomap\nrt-report\aisfm`(10.82 GB), `C:\codes\phomap\tmp\aisfm-bundle-venv`(0.88 GB). 실행 전에 사용자에게 다시 확인한다.
   - 12-08 12:00 KST: save는 끝났으나 status 프로세스가 끝나지 않아 120초 제한에 걸렸고, HTML이 생성되지 않았다(예약 작업 결과 124). 같은 계열의 I-34(status 120초 초과, 원인 미상)가 열려 있다.
   - 보고 사양이 두 곳에서 다르다. 문서 `NRT_HOURLY_CHAT_REPORT.md`는 H+4분 실행과 Artifact 게시, 실제 프롬프트는 정각 시작·스냅숏 최대 60초 대기·2시간 지속 문제 통보다.
4. 보고 사양 정본을 heliodata `docs/`에 둔다. 실제 프롬프트를 기준으로 하되 두 가지를 고친다.
   - 스냅숏 대기를 status 제한(120초)보다 길게 잡는다(예: 최대 3분). 12:00 KST 보고가 "확인 필요"로 나간 것은 스냅숏이 12:01:33에 저장됐기 때문이다.
   - 문제 통보 대상(PHOMAP 담당)을 없앤다. 상주 에이전트가 보고 뒤 직접 조사한다.
5. 보고 전환. 빈 시간과 중복 보고가 없게 한 시간 안에 끝낸다.
   1. 상주 에이전트가 자기 heartbeat를 만든다(`0 * * * *`, Asia/Seoul).
   2. 같은 시간 안에 `aa8ffbaa`가 자기 heartbeat `c076aa33`을 지운다.
   3. 다음 정각에 상주 에이전트의 보고만 도착했는지 확인한다.
6. 정리: 전환이 확인되면 예약 `6c44c104`를 지우고, `aa8ffbaa`와 `PHOMAP NRT` 워크스페이스를 archive한다.

1단계의 운영 권한

- 상태 조회, 보고, 수집기 단위 재시작(phomap 절차: Disable → 정지 → 고아 프로세스 확인 → Enable), 장애 조사.
- 수집 코드는 아직 phomap에 있으므로, 고칠 때는 phomap 저장소의 NRT 수집·보고 파일만 고친다.
- 삭제처럼 되돌리기 어려운 조치는 사용자 확인 뒤에 한다.

### 2단계: 수집 코드와 실행 이관

1. heliodata를 uv 프로젝트로 만들고 NRT 수집 코드를 옮긴다.
   - 의존이 적은 것부터 옮긴다: `nrt_queue`, `nrt_queue_metrics`, `nrt_bandwidth`, `aia_nrt`, `sidc_feed`, `network_retry`, `jsoc_guard`, 보고 작업(`nrt_report_job`, `nrt_status_report`, `nrt-delay-stats`).
   - 그다음 `nrt_products`와 수집 경로 모듈을 옮긴다. `jsoc.py` 비공개 함수는 heliodata 안의 공개 함수로 정리한다. 과학 모듈(aisfm, hipft 등)로 이어지는 import는 끊는다.
   - HTML 보고 페이지는 sunpy·reproject 의존이 커서 옮길지 따로 정한다.
2. 바꾸지 않는 것: 데이터 루트 `D:/raw/manifests/phomap/nrt`, `D:/raw` 배치 규칙(`rawarchive.layout`), 큐·카탈로그 형식, 감독자 뮤텍스 이름과 제품 잠금 파일, JSOC 장부 위치. 뮤텍스와 잠금을 그대로 두면 같은 서비스의 두 수집기가 동시에 돌 수 없다.
3. 실행 전환은 서비스 하나씩, 정각 전후를 피해서 한다.
   1. `\PHOMAP NRT n`을 Disable하고 정지한 뒤 고아 프로세스가 없는지 확인한다.
   2. `\HELIODATA NRT n`을 등록하고 시작한다.
   3. 다음 주기(5분)에 목록·다운로드·큐가 정상인지 확인한다.
   4. 되돌릴 때는 HELIODATA 작업을 Disable하고 PHOMAP 작업을 다시 Enable한다.
4. status report 작업도 같은 방식으로 옮기고 다음 정각 보고로 검증한다.
5. 하루 동안 문제가 없으면 소비자(PHOMAP Site, `aisync_nrt`, MERONA EUV 뷰어)가 phomap 수집 함수 대신 보유 카탈로그나 heliodata를 쓰게 바꾼다. 그 뒤 phomap의 NRT 수집 코드를 지운다.

### 3단계: 통일 DB 편입 (별도 설계)

- NRT 큐, 카탈로그, 수신 기록을 heliodata 통일 DB로 정리한다. `\PHOMAP Raw Catalog`, SCI 수집 등 다른 수집도 같은 DB로 모은다.
- 데이터 루트 이름(`manifests/phomap/nrt`) 변경은 소비자 정리 뒤 결정한다.

## 6. 계속 지킬 운영 조건 (phomap에서 승계)

- NRT가 최우선이다. 다른 대량 작업은 정각 전후를 피한다.
- D: 여유가 9.1%로 기준(10%)보다 낮다. 새 대량 쓰기 전에 사용자에게 확인한다.
- 예약 작업은 정지 전에 Disable한다. 그러지 않으면 1분 안에 다시 뜬다.
- JSOC 요청은 1초 간격, URL당 시간당 20회까지다(공유 장부).
- 수집기 대역폭 합계는 500,000 B/s다.

## 7. 사용자 결정

1. 범위: 1단계만 할지, 2단계까지 이어갈지. 권장: 1단계를 바로 하고, 보고가 안정되면 2단계.
2. 상주 에이전트 모델: `codex-worker` 프로필 권장(`aa8ffbaa`는 같은 모델의 low).
3. 1단계 동안 상주 에이전트가 phomap의 NRT 수집·보고 코드를 고쳐도 되는지. 권장: 허용.
4. 전환 확인 뒤 `aa8ffbaa`와 `PHOMAP NRT` 워크스페이스 archive, 예약 `6c44c104` 삭제. 권장: 진행.
