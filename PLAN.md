# PLAN: aa8ffbaa의 NRT 업무를 HELIODATA NRT로 옮기기

작성 2026-12-08. 이 파일은 계획이며 지침이 아니다. 모든 단계가 끝나면 지운다.

## 목표 상태

- Paseo heliodata 프로젝트(`prj_48f360763f0799f5`) 아래 워크스페이스 `HELIODATA NRT`가 있고, 그 안의 상주 에이전트가 `aa8ffbaa-93b6-4724-8b2e-0f47cf77ead9`가 하던 NRT 업무를 맡는다: 매시 정각 보고, NRT 운영 대화, 장애 대응.
- NRT 수집기 8개와 상태 보고 작업이 heliodata 코드로 돈다. 데이터 루트 `D:/raw/manifests/phomap/nrt`는 그대로 둔다.
- `aa8ffbaa`, phomap의 `PHOMAP NRT` 워크스페이스, 옛 보고 예약 `6c44c104`, `\PHOMAP NRT *` 예약 작업은 정리된다.

## 현재 상태 (2026-12-08 14:17–14:22 KST 확인)

- `aa8ffbaa`: Codex `gpt-6.2-sol`(low, full-access), 워크스페이스 `PHOMAP NRT` `wks_c525dbc7dba7e539`(`C:\codes\phomap`), idle. 자기 heartbeat `c076aa33`(`0 * * * *`, Asia/Seoul)으로 매시 보고하고 있고, 13:00과 14:00 보고는 정상이었다.
- 옛 보고 예약 `6c44c104`(매 정각 새 Codex 에이전트)는 일시 중지 상태다.
- 수집: `\PHOMAP NRT 1`~`8`이 phomap `.venv`로 돌고 있다. `\PHOMAP NRT status report`의 14:00 결과는 0(성공)이다. `\PHOMAP Raw Catalog`, `\PHOMAP Site`도 돌고 있다.
- heliodata: 원격 `origin`(GitHub `mgjeon/heliodata`)이 생겼고, 옛 코드는 `reference/heliodata-v0`로 옮겨졌다(`f30e8e3`). phomap 수집 코드를 옮기는 작업이 미커밋 상태로 작업 트리에 있다(14:05–14:10 작성).
  - `src/heliodata` 43개 모듈: `nrt_products`, `nrt_queue`, `raw_catalog`, `raw_store`, `observation_store`, `sci_archive` 등
  - `scripts` 19개, `tests` 38개
  - `pyproject.toml`: heliodata 0.2.0, uv, `rawarchive`(MERONA) 경로 의존
- HELIODATA NRT 워크스페이스는 아직 없다.

## 미결 사항

- 정각 HTML 누락: 12:00은 status 단계가 120초 제한을 넘겨 html 단계를 건너뛰었다(작업 결과 124). 13:00은 원인을 아직 모른다. 14:00은 정상이다.
- status 단계 120초 초과의 원인(phomap I-34)이 밝혀지지 않았다.
- 지금 보고 프롬프트는 스냅숏을 60초만 기다린다. 12:00 스냅숏은 12:01:33에 저장돼 12:00 보고가 "확인 필요"로 나갔다.
- 지금 보고 프롬프트가 참조하는 phomap `docs/HANDOFF-main.md`가 phomap main에서 없어졌다.
- HTML 보고 페이지 코드(phomap `scripts/nrt_report_page.py`, `solar_image_viewer`)는 이식 목록에 없다.
- 끝난 일: AISFM 산출물 두 경로(`F:\phomap\nrt-report\aisfm`, `C:\codes\phomap\tmp\aisfm-bundle-venv`)는 14:17 확인 때 이미 지워져 있었다.

## 결정 대기

1. 순서: 1단계(운영 인수)를 끝낸 뒤 2단계 실행 전환을 한다. 이미 시작된 코드 이식(2.1)은 병행한다. 권장: 이대로.
2. 상주 에이전트: 프로필 `codex-worker`(Codex `gpt-6.2-sol`, full-access, medium). 권장: 이대로.
3. 2단계 실행 전환 전까지 상주 에이전트가 phomap의 NRT 수집·보고 파일을 고쳐도 되는지. 권장: 허용.
4. 1단계 확인 뒤 `aa8ffbaa`와 `PHOMAP NRT` 워크스페이스 archive, 예약 `6c44c104` 삭제. 권장: 진행.
5. 2단계 범위: `\PHOMAP Raw Catalog` 작업도 함께 옮길지, phomap의 NRT 수집 코드와 `\PHOMAP NRT *` 작업을 언제 지울지.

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

- [ ] 2.1 코드 이식(진행 중, 미커밋): phomap 수집·보고 코드를 `src/heliodata`, `scripts`, `tests`로 옮긴다.
- [ ] 2.2 시험: heliodata uv 환경에서 이식한 시험이 모두 통과한다. 이식하지 않은 HTML 보고 페이지를 어떻게 할지 정한다.
- [ ] 2.3 커밋하고 푸시한다.
- [ ] 2.4 수집기 전환(서비스 하나씩, 정각 전후를 피한다):
  1. `\PHOMAP NRT n`을 Disable하고 정지한 뒤 고아 프로세스가 없는지 본다.
  2. `\HELIODATA NRT n`을 등록하고 시작한다.
  3. 다음 수집 주기(5분)의 목록·다운로드·큐를 확인한다.
  4. 문제가 있으면 HELIODATA 작업을 Disable하고 PHOMAP 작업을 다시 Enable한다.
  - 데이터 루트, 감독자 뮤텍스와 제품 잠금 이름, JSOC 요청 장부 위치는 바꾸지 않는다. 뮤텍스와 잠금이 같으면 같은 서비스의 수집기 두 개가 동시에 돌 수 없다.
- [ ] 2.5 status report 작업을 같은 방식으로 전환하고 다음 정각 보고로 확인한다.
- [ ] 2.6 하루 관찰: 8개 수집기와 정각 보고가 heliodata 코드로 정상인지 본다.
- [ ] 2.7 phomap 정리(결정 5): 소비자(PHOMAP Site, `aisync_nrt`, MERONA EUV 뷰어)가 heliodata나 보유 카탈로그를 쓰게 바꾼 뒤, phomap의 NRT 수집 코드와 `\PHOMAP NRT *` 작업을 지운다.

## 참고

- 설계 원본: 커밋 `a229c73`의 `docs/HELIODATA_NRT.md`(현재 구성, 코드 결합도, 소비자 조사).
- phomap 운영 문서: `docs/NRT_COLLECTION.md`, `docs/NRT_MONITOR.md`, `docs/NRT_HOURLY_CHAT_REPORT.md`, `docs/NRT_CUTOVER.md`.
