# PLAN: aa8ffbaa의 NRT 업무를 HELIODATA NRT로 옮기기

작성 2026-12-08, 갱신 2026-12-08 14:45 KST. 이 파일은 계획이며 지침이 아니다. 모든 단계가 끝나면 지운다.

## 사용자 지시

- 2026-12-08 13:55 KST: aa8ffbaa-93b6-4724-8b2e-0f47cf77ead9를 이전할 수 있도록 한다. HELIODATA가 데이터 수집 코드를 전부 갖고, 분리된 HELIODATA NRT 워크스페이스를 띄울 수 있게 한다. GitHub `mgjeon/heliodata`를 origin으로 하고, 원격에 이미 있던 코드는 참조 코드로 쓴다.
- 2026-12-08 14:42 KST, PHOMAP 에이전트(`c6671ded`)가 사용자 지시로 통보: PHOMAP의 데이터 관할을 모두 HELIODATA로 넘긴다. 대상은 `D:/raw` 원본 정본, 보유 카탈로그 `D:/raw/manifests/raw-catalog.sqlite3`, 수집 상태 `D:/raw/manifests/phomap/{nrt,sci}`, 예약 작업(`PHOMAP NRT 1~8`, `PHOMAP Raw Catalog`, `PHOMAP NRT status report`), SCI 수집이다. 앞으로 PHOMAP은 `C:/codes/phomap`과 `G:/phomap`만 다룬다. PHOMAP은 사용자 승인 없이 자기 예약 작업을 멈추지 않는다.

## 목표 상태

- HELIODATA가 phomap의 데이터 수집 코드(NRT, SCI, 보유 카탈로그)를 전부 갖고, `D:/raw`와 보유 카탈로그의 유일한 쓰기 주체다.
- Paseo heliodata 프로젝트(`prj_48f360763f0799f5`) 아래 워크스페이스 `HELIODATA NRT`가 있고, 그 안의 상주 에이전트가 `aa8ffbaa`가 하던 NRT 업무를 맡는다: 매시 정각 보고, NRT 운영 대화, 장애 대응.
- NRT 수집기 8개, 보유 카탈로그 동기화, 상태 보고 작업이 heliodata 코드로 돈다. 데이터 루트 `D:/raw/manifests/phomap/nrt`는 그대로 둔다.
- PHOMAP 등 소비자는 결정 6의 방식으로 입력을 받는다.
- `aa8ffbaa`, phomap의 `PHOMAP NRT` 워크스페이스, 옛 보고 예약 `6c44c104`, `\PHOMAP NRT *`·`\PHOMAP Raw Catalog` 예약 작업은 정리된다.

## 현재 상태 (2026-12-08 14:43 KST)

- `aa8ffbaa`: Codex `gpt-6.2-sol`(low, full-access), 워크스페이스 `PHOMAP NRT` `wks_c525dbc7dba7e539`(`C:\codes\phomap`), idle. 자기 heartbeat `c076aa33`(`0 * * * *`, Asia/Seoul)으로 매시 보고하고 있고, 13:00과 14:00 보고는 정상이었다.
- 옛 보고 예약 `6c44c104`(매 정각 새 Codex 에이전트)는 일시 중지 상태다.
- 수집: `\PHOMAP NRT 1`~`8`이 phomap `.venv`로 돌고 있다. `\PHOMAP NRT status report`의 14:00 결과는 0(성공)이다. `\PHOMAP Raw Catalog`, `\PHOMAP Site`도 돌고 있다. SCI 수집 프로세스는 돌고 있지 않다.
- 코드 이식: 이전 세션(`87db93d1`)이 13:55 지시로 시작했다가 14:11 컴퓨터 재시작으로 중단됐고, 이 세션이 이어서 끝냈다(`6123765`, 시험 380개 통과). 이식 기준 phomap 커밋 `8e4a0b0` 이후 phomap의 수집 코드는 바뀌지 않았다(14:43 확인).
- HELIODATA NRT 워크스페이스는 아직 없다.

## 미결 사항

- 정각 HTML 누락: 12:00은 status 단계가 120초 제한을 넘겨 html 단계를 건너뛰었다(작업 결과 124). 13:00은 원인을 아직 모른다. 14:00은 정상이다.
- status 단계 120초 초과의 원인(phomap I-34)이 밝혀지지 않았다.
- 지금 보고 프롬프트는 스냅숏을 60초만 기다린다. 12:00 스냅숏은 12:01:33에 저장돼 12:00 보고가 "확인 필요"로 나갔다.
- 지금 보고 프롬프트가 참조하는 phomap `docs/HANDOFF-main.md`가 phomap main에서 없어졌다.
- phomap에 남긴 소비자·과학 코드:
  - NRT HTML 보고 페이지. heliodata 정각 보고 작업이 `--html-repo C:\codes\phomap`으로 phomap 환경에서 실행하므로, 전환 뒤에도 HTML은 phomap의 `scripts/nrt_report_page.py`와 `.venv`에 의존한다.
  - SCI 모니터링 페이지(`sci-archive.py page`)와 지도 범위 점검(`local-maps`)
  - 품질 탈락 자료를 연구용으로 가져오는 함수, 과학용 JSOC 검색 함수
- 끝난 일: AISFM 산출물 두 경로(`F:\phomap\nrt-report\aisfm`, `C:\codes\phomap\tmp\aisfm-bundle-venv`)는 14:17 확인 때 이미 지워져 있었다.

## 결정 대기

1. 순서: 코드 이식(2.1–2.3)은 끝났다. 1단계(운영 인수)를 한 뒤 2단계 실행 전환(2.4–)을 한다. 권장: 이대로.
2. 상주 에이전트: 프로필 `codex-worker`(Codex `gpt-6.2-sol`, full-access, medium). 권장: 이대로.
3. 2단계 실행 전환 전까지 상주 에이전트가 phomap의 NRT 수집·보고 파일을 고쳐도 되는지. 권장: 허용.
4. 1단계 확인 뒤 `aa8ffbaa`와 `PHOMAP NRT` 워크스페이스 archive, 예약 `6c44c104` 삭제. 권장: 진행.
5. phomap의 수집 코드와 `\PHOMAP NRT *`·`\PHOMAP Raw Catalog` 작업을 언제 지울지. 권장: 2.9에서 소비자 전환이 끝난 뒤.
6. PHOMAP의 지도 입력 방식.
   - 권장: 원본을 복사하지 않는다. PHOMAP은 HELIODATA 보유 카탈로그를 읽기 전용으로 조회(`heliodata.raw_catalog.find`, 또는 `raw-catalog.sqlite3`를 `mode=ro`로)해 `D:/raw` 원본 경로를 받고, 그 자리에서 읽기만 한다. `G:/phomap`에는 PHOMAP 산출물만 둔다. 원본이 한 벌이라 중복과 최신성 문제가 없고, 여유 공간이 기준보다 적은 D:에서 사본을 만들 일도 없다.
   - 이 방식은 PHOMAP이 `D:/raw`를 읽기 전용으로 읽는 것을 전제로 한다. PHOMAP이 D:를 전혀 읽지 않아야 한다면, HELIODATA가 필요한 원본을 `G:/phomap` 아래로 복사해 주는 방식이 대안이다(저장 공간이 두 배로 들고, provider 갱신 때 사본을 다시 맞춰야 한다).

## 1단계: 운영 인수 (수집기는 phomap에서 계속 실행)

- [ ] 1.1 워크스페이스 생성: `create_workspace(isolation=local, path=C:\codes\heliodata, projectId=prj_48f360763f0799f5, title="HELIODATA NRT")`.
- [ ] 1.2 상주 에이전트 생성(결정 2). 제목 `HELIODATA NRT`, 완료 알림 끔.
- [ ] 1.3 인수: 상주 에이전트가 `aa8ffbaa`에게 진행 중인 일과 미결 사항을 받아 이 파일의 미결 사항에 반영한다.
- [ ] 1.4 보고 프롬프트 작성: 예약 `6c44c104`의 프롬프트를 바탕으로 다음을 바꾼다.
  - 제목을 `HELIODATA NRT · YYYY-MM-DD HH:00 UTC (HH:00 KST)`로 한다.
  - `HANDOFF-main.md` 참조를 뺀다.
  - 스냅숏 대기를 status 제한(120초)보다 긴 최대 3분으로 늘린다.
  - PHOMAP 담당에게 알리는 대신 상주 에이전트가 보고 뒤 직접 조사한다.
- [ ] 1.5 보고 전환(같은 한 시간 안에 끝낸다): 상주 에이전트가 heartbeat(`0 * * * *`, Asia/Seoul)를 만들고, `aa8ffbaa`가 자기 heartbeat `c076aa33`을 지운다.
- [ ] 1.6 확인: 다음 두 정각 보고가 HELIODATA NRT 대화에만 도착한다.
- [ ] 1.7 정리(결정 4).

## 2단계: 수집 코드와 실행 이관

- [x] 2.1 코드 이식 (phomap 기준 커밋 `8e4a0b0`)
  - [x] GitHub `mgjeon/heliodata`를 origin으로 연결하고, 옛 코드를 `reference/heliodata-v0`로 옮겼다(`f30e8e3`).
  - [x] 수집 모듈 43개를 `src/heliodata`로 옮겼다. 어느 모듈도 phomap을 불러오지 않는다. `jsoc.py`는 수집기가 쓰는 JSOC 클라이언트 함수만 남겼다. 설정은 `heliodata.toml`과 `HELIODATA_ROOT_*` 환경 변수로 바꿨다.
  - [x] SCI 다운로드(`sci_fetch`, `sci_transfer`의 수집 부분)와 명령 `scripts/sci-archive.py`(`page`, `local-maps` 제외)를 옮겼다.
  - [x] 운영 스크립트를 `scripts`로 옮겼다: 작업 등록(`install-collectors.ps1`, `install-nrt-status-report.ps1`), 감독자, 상태 보고 작업, rollout 정지, 큐 유지보수.
  - [x] 시험을 `tests`로 옮겼다. 과학 기능만 검사하는 시험은 뺐다.
- [x] 2.2 `uv run --locked pytest`: 380개 모두 통과. 모든 PowerShell 스크립트 구문 검사 통과.
- [x] 2.3 커밋 `6123765`, 푸시함.
- [ ] 2.4 NRT 수집기 전환(사용자 승인 뒤, 서비스 하나씩, 정각 전후를 피한다):
  1. `\PHOMAP NRT n`을 Disable한다.
  2. `scripts\stop-nrt-rollout.ps1 -Repo C:\codes\phomap -Service <서비스>`로 멈출 프로세스를 확인하고, `-Stop -ProcessId`로 멈춘다. 고아 프로세스가 없는지 본다.
  3. `scripts\install-collectors.ps1 -Only <서비스>`로 `\HELIODATA NRT n`을 등록하고 시작한다. 같은 서비스의 PHOMAP 작업이 Enable 상태면 이 스크립트가 등록을 거부한다.
  4. 다음 수집 주기(5분)의 목록·다운로드·큐를 확인한다.
  5. 문제가 있으면 HELIODATA 작업을 Disable하고 PHOMAP 작업을 다시 Enable한다.
  - 데이터 루트, 감독자 뮤텍스와 제품 잠금 이름, JSOC 요청 장부 위치는 바꾸지 않았다. 뮤텍스와 잠금이 같으므로 같은 서비스의 수집기 두 개가 동시에 돌 수 없다.
- [ ] 2.5 보유 카탈로그 동기화 전환: 같은 방식으로 `\PHOMAP Raw Catalog`를 `scripts\install-collectors.ps1 -Only raw-catalog`(`\HELIODATA Raw Catalog`)로 넘긴다.
- [ ] 2.6 status report 작업을 `scripts\install-nrt-status-report.ps1 -HtmlRepo C:\codes\phomap`으로 같은 방식으로 전환하고, 다음 정각 보고로 확인한다.
- [ ] 2.7 SCI 수집: 이후 SCI 수집은 heliodata `scripts/sci-archive.py`로만 실행한다(지금 돌고 있는 SCI 수집 없음).
- [ ] 2.8 하루 관찰: 8개 수집기, 보유 카탈로그, 정각 보고가 heliodata 코드로 정상인지 본다.
- [ ] 2.9 phomap 정리(결정 5, 6): 소비자(PHOMAP Site, `aisync_nrt`, MERONA EUV 뷰어)가 결정 6의 방식으로 입력을 받게 바꾼 뒤, phomap의 수집 코드와 `\PHOMAP NRT *`·`\PHOMAP Raw Catalog` 작업을 지운다.

## 조율

- PHOMAP(`c6671ded`): 전환이 끝날 때까지 phomap의 수집 코드(`nrt_*`, `raw_*`, `sci_*`, `jsoc*`, `scripts/keep-nrt-running.ps1` 등)를 바꾸지 않도록 요청했다. 고칠 일이 생기면 HELIODATA에 알린다.

## 참고

- 설계 원본: 커밋 `a229c73`의 `docs/HELIODATA_NRT.md`(현재 구성, 코드 결합도, 소비자 조사).
- 이식 기록: Claude 세션 `87db93d1-a35b-4a05-a9ed-166ef741cff8` 대화 기록, 커밋 `6123765`.
- phomap 운영 문서: `docs/NRT_COLLECTION.md`, `docs/NRT_MONITOR.md`, `docs/NRT_HOURLY_CHAT_REPORT.md`, `docs/NRT_CUTOVER.md`, `docs/OPERATIONS.md`, `docs/SOURCE_DATA_LAYOUT.md`, `docs/SCI_ARCHIVE.md`.
