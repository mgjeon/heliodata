# PLAN: HELIODATA가 데이터 수집을 넘겨받기

이 파일은 계획이며 지침이 아니다. 모든 단계가 끝나면 지운다.

## 목표

PHOMAP이 하던 데이터 수집(NRT, SCI, 보유 카탈로그, `D:/raw`)과 `aa8ffbaa`의 NRT 운영(매시 보고, 장애 대응)을 HELIODATA가 맡는다.

## 단계

- [x] 1. 수집 코드를 heliodata로 이식한다. (`6123765`, 시험 380개 통과)
- [ ] 2. Paseo에 `HELIODATA NRT` 워크스페이스와 상주 에이전트를 만들고, 매시 보고를 `aa8ffbaa`에게서 넘겨받는다.
- [ ] 3. 예약 작업을 PHOMAP에서 HELIODATA로 하나씩 옮긴다: NRT 수집기 1~8, Raw Catalog, status report.
  - 한 작업씩: PHOMAP 작업 Disable → 프로세스 정지 → `scripts\install-collectors.ps1 -Only <서비스>` → 다음 주기 확인. 문제가 있으면 되돌린다. 옮길 때마다 PHOMAP 세션에 알린다.
  - status report는 HTML 단계 없이 등록한다(phomap 폴더에 의존하지 않는다).
- [ ] 4. 3단계가 끝나면 바로 phomap의 수집 코드·예약 작업, `aa8ffbaa`, `PHOMAP NRT` 워크스페이스를 정리한다. phomap 수집 코드를 불러 쓰는 PHOMAP Site와 MERONA EUV 뷰어는 옮기지 않고 종료한다(PHOMAP Site는 12-08 15:10에 멈췄고, `\PHOMAP Site` 작업 삭제만 남았다).

## 결정 대기

- 2·3단계 시작 승인 (운영 중인 수집을 건드린다)
- PHOMAP 지도 입력 방식: `raw-catalog.sqlite3`를 읽기 전용으로 조회해 `D:/raw`를 제자리에서 읽기(권장, PHOMAP도 같은 안) 또는 `G:/phomap`으로 복사
- HTML 현황 페이지(NRT HTML 보고, SCI 모니터링 페이지): HELIODATA로 옮기기 또는 없애기
- 상주 에이전트 모델: `codex-worker` (권장)
