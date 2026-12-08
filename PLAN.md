# PLAN

## 다 끝난 뒤의 모습

- HELIODATA가 PHOMAP의 데이터 수집(NRT, SCI, 보유 카탈로그, `D:/raw`)을 모두 맡고, 예약 작업 `HELIODATA NRT 1~8`, `HELIODATA Raw Catalog`, `HELIODATA NRT status report`가 heliodata 코드로 돈다.
- Paseo `HELIODATA NRT` 워크스페이스의 상주 에이전트(`4e4c467e`, heartbeat `90b3abb4`)가 매시 보고와 NRT 운영을 맡는다.
- PHOMAP은 `raw-catalog.sqlite3`를 읽기 전용으로 조회해 `D:/raw`를 제자리에서 읽는다. HTML 현황 페이지, PHOMAP Site, MERONA EUV 뷰어는 없다.
- phomap의 수집 코드·예약 작업, `aa8ffbaa`, `PHOMAP NRT` 워크스페이스, 예약 `6c44c104`는 정리됐다.

## 할일

- [x] 수집 코드를 heliodata로 이식 (`6123765`, 시험 380개 통과)
- [x] HELIODATA NRT 워크스페이스·상주 에이전트 생성, 매시 보고 heartbeat 전환 (`aa8ffbaa`의 `c076aa33` 삭제)
- [x] NRT 수집기 1~8 전환 (12-08 15:17~15:29, 서비스마다 첫 주기 확인)
- [x] Raw Catalog 전환 (15:30)
- [x] status report 전환, HTML 없이 등록 (15:46, 점검 스크립트 `6be69d6`)
- [ ] 16:00 정각 상태 보고와 상주 에이전트 첫 보고 확인
- [ ] 16:10 이후 Raw Catalog 동기화 기록, HMI maps 실제 목록 조회 확인
- [ ] PHOMAP에 status report 전환 알림(10/10)
- [ ] 정리: phomap 수집 코드·예약 작업(PHOMAP 세션), `aa8ffbaa`·`PHOMAP NRT` 워크스페이스 archive, 예약 `6c44c104` 삭제, MERONA EUV 뷰어 종료

## 사용자 승인이 필요한 것

- [x] 수집 전환 시작 (12-08, PHOMAP 세션에서 승인)
- [x] 전환 직후 정리, PHOMAP Site·MERONA EUV 뷰어 종료 (12-08)
- [ ] phomap에서 지울 수집 코드·예약 작업 목록 (PHOMAP 세션이 목록을 올린다)
