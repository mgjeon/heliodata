# PLAN

진행 중인 작업 계획. 지침이 아니며, 모두 끝나면 지운다.

## 다 끝난 뒤의 모습

- HELIODATA가 다루는 곳은 `C:/codes/heliodata`(코드), `D:/raw`(관측 원본과 카탈로그), `H:/heliodata`(임시 산출물), 공용 잠금 `C:/codes/resource/locks`뿐이다.
- HELIODATA가 데이터 수집(NRT, SCI, 보유 카탈로그, `D:/raw`)을 모두 맡는다. 예약 작업 `HELIODATA NRT 1~8`, `HELIODATA Raw Catalog`, `HELIODATA NRT status report`가 heliodata 코드로 돈다.
- Paseo `HELIODATA NRT` 워크스페이스의 상주 에이전트(`4e4c467e`, heartbeat `90b3abb4`)가 매시 보고와 NRT 운영을 맡는다.
- PHOMAP은 카탈로그를 읽기 전용으로 조회해 `D:/raw`를 읽기만 한다. HTML 현황 페이지, PHOMAP Site, MERONA EUV 뷰어는 없다.
- `aa8ffbaa`, `PHOMAP NRT` 워크스페이스, 예약 `6c44c104`는 정리됐다.

## 할 일 (16/22)

- [x] **1. 수집 코드 이식** (3/3)
  - [x] GitHub heliodata를 origin으로, 옛 코드는 `reference/heliodata-v0`로 (`f30e8e3`)
  - [x] 수집 모듈·운영 스크립트·시험 이식 (`6123765`, 시험 380개 통과)
  - [x] 점검 스크립트 `nrt_health.py` 이식 (`6be69d6`)
- [x] **2. 매시 보고 인수** (3/3)
  - [x] HELIODATA NRT 워크스페이스·상주 에이전트 생성
  - [x] 상주 에이전트 heartbeat `90b3abb4` 등록
  - [x] `aa8ffbaa`의 heartbeat `c076aa33` 삭제
- [x] **3. 예약 작업 전환** (10/10)
  - [x] PHI-FDT, EUI-FSI, STEREO-A EUVI, SDO HMI (15:17~15:26)
  - [x] SDO AIA, HMI maps, GONG maps, ADAPT maps (15:27~15:29)
  - [x] NRT 1~8 각 첫 주기 확인
  - [x] Raw Catalog 전환 (15:30)
  - [x] status report 전환, HTML 없이 (15:46)
  - [x] PHOMAP 쪽 11개 작업 Disabled
  - [x] PHOMAP에 1~8 전환 알림
  - [x] PHOMAP Site 정지 (PHOMAP, 15:10)
  - [x] 상태 보고 16:00·17:00 저장, 상주 에이전트 17:00 보고 확인
  - [x] Raw Catalog 동기화(16:31~16:38), HMI maps 목록 조회(17:19) 확인
- [ ] **4. 정리** (0/3)
  - [ ] `aa8ffbaa`·`PHOMAP NRT` 워크스페이스 archive, 예약 `6c44c104` 삭제
  - [ ] MERONA EUV 뷰어 종료 (MERONA 세션에 요청)
  - [ ] phomap 수집 코드·예약 작업 삭제 확인 (PHOMAP 세션이 진행, 21:10 예약)
- [ ] **5. 다루는 곳 맞추기** (0/3)
  - [ ] 임시 산출물 기본값 `H:/phomap` → `H:/heliodata` (`roots.py` scratch)
  - [ ] 옛 prep 기본값 `F:/phomap`(`nrt_archive`) 의존 없애기
  - [ ] 시험과 실제 수집기로 확인

## 사용자 승인이 필요한 것 (3/4)

- [x] 수집 전환 시작: 승인되어 3번 진행 (12-08)
- [x] 전환 직후 정리, PHOMAP Site·MERONA EUV 뷰어 종료: 승인되어 4번 진행 (12-08)
- [x] phomap 수집 코드 정리안: 승인되어 PHOMAP이 목록 재확인 없이 진행 (12-08)
- [ ] JSOC 요청 장부 `%LOCALAPPDATA%/jsoc-guard`(여러 프로젝트가 함께 쓰는 PC 전체 장부)를 범위 예외로 둘지: 승인하면 지금처럼 쓰고, 아니면 옮기기를 5번에 넣는다
