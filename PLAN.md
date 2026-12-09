# PLAN

진행 중인 작업 계획. 지침이 아니며, 모두 끝나면 지운다.

## 다 끝난 뒤의 모습

- HELIODATA가 다루는 곳은 `C:/codes/heliodata`(코드), 데이터 전용 드라이브 `D:`·`E:`·`F:`(관측 원본과 카탈로그), `H:/heliodata`(임시 산출물), 공용 잠금 `C:/codes/resource/locks`뿐이다.
- HELIODATA가 데이터 수집(NRT, SCI, 보유 카탈로그, `D:/raw`)을 모두 맡는다. 예약 작업 `HELIODATA NRT 1~8`, `HELIODATA Raw Catalog`, `HELIODATA NRT status report`가 heliodata 코드로 돈다.
- Paseo `HELIODATA NRT` 워크스페이스의 상주 에이전트(`4e4c467e`, heartbeat `90b3abb4`)가 매시 보고와 NRT 운영을 맡는다.
- PHOMAP은 카탈로그를 읽기 전용으로 조회해 `D:/raw`를 읽기만 한다. HTML 현황 페이지, PHOMAP Site, MERONA EUV 뷰어는 없다.
- `aa8ffbaa`, `PHOMAP NRT` 워크스페이스, 예약 `6c44c104`는 정리됐다.

## 할 일 (45/52)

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
- [x] **4. 정리** (3/3)
  - [x] `aa8ffbaa`·`PHOMAP NRT` 워크스페이스 archive, 예약 `6c44c104` 삭제 (17:36)
  - [x] MERONA EUV 뷰어 종료 (실행 중 아님, 8770 포트 닫힘, MERONA 확인 17:4x)
  - [x] phomap 수집 코드·예약 작업 삭제 확인 (예약 작업 11개 21:30, 수집 코드 phomap `c72053b`, 23:30 확인)
- [x] **5. 다루는 곳 맞추기** (4/4)
  - [x] 임시 산출물 기본값 `H:/phomap` → `H:/heliodata` (`81cb871`)
  - [x] 옛 prep 기본값 `F:/phomap` 의존 없애기 (`81cb871`)
  - [x] JSOC 요청 장부를 `D:/raw/manifests/jsoc-guard`로 옮기기 (`0b278be`, 17:32부터 새 장부에 기록)
  - [x] 시험 383개 통과, 수집기·Raw Catalog 재시작 뒤 9개 모두 복귀 (17:34)
- [ ] **6. 다른 프로젝트의 수집을 HELIODATA로** (3/4, 12-09 08:00까지)
  - [x] MERONA: 다운로드 코드·jsoc_guard 제거, 카탈로그 읽기로 전환 (MERONA `b8cc83ec`, `045be8ec`), 필요한 자료 목록 받음 (8번)
  - [x] AISFM Next: 다운로드 실행 없음, 필요한 자료 목록 받음 (7번)
  - [x] AISFM Anti-Hale: 다운로드 코드 전부 삭제, provider 호출 0건, 오프라인 전체 재현이 기존 결과와 바이트 일치 (Antigravity `69eec0b5`, Anti-Hale `851e463`·`4b4b4c6`, 12-09 03:25, 남은 parfive·JSOC 보조 함수까지 제거)
  - [ ] 받은 목록 중 카탈로그에 없는 자료를 HELIODATA 수집기에 넣기

- [ ] **7. AISFM Next가 쓰던 자료를 HELIODATA로** (7/10, 새 자료는 F:에 저장, F: 여유 1,826 GB)
  - [x] 이미 받은 `E:/sdo`(AIA·HMI 2010~2025, 하루 2회)와 `E:/sdo_pointing`을 그 자리에서 등록 (junction `D:/raw/e-sdo`, `D:/raw/series/jsoc/aia-master-pointing`과 분류 규칙 `1439965`, 카탈로그에 e-sdo 103,444개·series 17,455개 확인 12-09 01:40)
  - [x] 공통 수집기 `heliodata.on_demand`(목록 → `sci_fetch`로 받기, 카탈로그에 이미 있는 이름은 건너뜀)와 `D:/raw/f-raw` → `F:/raw` junction, 카탈로그가 f-raw를 같은 규칙으로 분류 (`a351339`, 명세는 AISFM Next 회신 12-09)
  - [x] MDI `mdi.fd_M_96m_lev182`: 중지 전에 받은 160건(237 MB, 2010-04-30~05-11, F:/raw)만 남기고 더 받지 않음(사용자 결정 12-09, 이어받기 금지)
  - [ ] PHI L2 bmag·binc·bazi·bamb·icnt 2022~ (코드 있음, SOAR가 이 PC에서 연결 리셋이라 목록 못 만듦)
  - [ ] PHI LL02 icnt: SOAR(코드 있음, SOAR 기다림), MPS `PHI_LL`(아직 없음)
  - [ ] EIT L1 171·195·304(VSO), STEREO-B EUVI 195(SSC), LASCO C2·C3 2012-03-08 한 장면
  - [x] JPL Horizons 관측자 위치: SOHO 2010~2026-12-08, STEREO-B 2010~2014-10-01 추가(`bcbbc57`), AISFM Next에 경로 알림 (12-09)
  - [x] AISFM Next가 직접 받았던 G:/aisfm-next/download FITS 97개를 F:/raw에 provider 이름으로 등록(95개 복사, EUI 2개는 이미 보유), G:·F:·카탈로그 SHA 전수 일치. 목록 `D:/raw/manifests/imports/aisfm-next-20261209/placed.tsv`, AISFM Next에 알림 (12-09 13:0x). G: 사본 삭제는 AISFM Next가 함
  - [x] 카탈로그 묶음(`sets`) 기능과 조회 방법을 AISFM Next에 알림 (`db2634c`)
  - [x] AISFM 4.1 fold별 원본 목록(`H:/aisfm-next/sets-20261209/out`, f1·f2·f3 × train·val·test)을 `aisfm-4.1-f<n>-<쓰임>` 묶음 9개(304,370개)와 `aisfm-next-preprocess-sdo-inputs`(101,260개)로 등록, 모두 카탈로그 경로와 연결 (12-09 01:40). 서로 다른 원본 101,260개 중 무작위 300개(3.36 GB) SHA-256이 TSV와 모두 일치 (02:0x). TSV는 `G:/aisfm-next/provenance/heliodata-sets-20261209/`로 옮겨짐(확인)

- [ ] **8. MERONA가 쓰던 자료를 HELIODATA로** (4/6)
  - [x] 작은 자료 수집기 `heliodata.series`(`bfa5a88`, `df53d0e`, `a10ed1a`): Kp, Dst 324개월, SWPC 실시간, Horizons, TS05 입력, OMNI 사건 달 받음(415개, 198 MB). 정기 갱신은 없앰: NRT 밖 자료는 필요할 때 받음
  - [ ] Gaia DR3 별 목록(MERONA가 필요할 때 일식 날짜별). DONKI CMEAnalysis는 2010-01~2026-12 월별 204개(레코드 10,548개, 7.8 MB) 받음 (`4c4559b`, 개인 키 `NASA_API_KEY`, 12-09 10:32)
  - [ ] 큰 자료(저장 위치 결정 기다림): 현장 관측 CDF(PSP, STEREO-A, ACE, SolO), GONG mrbqs·mrmqs, STEREO COR1·COR2(COR1 pB 편광 3장 묶음 2007~현재 포함, 우선 2017-08-20~09-11과 2024-07 전후)와 LASCO C2·C3, WSA-ENLIL(NODD·NCEI), CCMC iSWA WSA, 일식 영상
  - [ ] MERONA에 받는 방법 알리기
  - [x] D:의 PSP CDF 319개·zenodo 2개·silso 3개 카탈로그 등재(`.cdf`·`.nc`·`archive/`·`index/` 인식, `3560e5e`·`d697bfc`), G: 관측 원자료 192개 중 provider 원본 142개를 F:/raw에 등록(130개 복사, 12개 기존 연결, SHA 전수 일치, MERONA 산출물·이름 불명 45개 제외). 목록 `D:/raw/manifests/imports/merona-20261209/placed_obs.tsv`, MERONA에 알림 (12-09 13:4x)
  - [x] NODD WSA-ENLIL MRID 57874(S3 353개 38.68 GB)를 `F:/raw/series/noaa-nodd/wsa-enlil/`에 미러링: ETag 일치 175개는 G:에서 복사(SHA 대조), 178개는 S3에서, 353개 모두 S3 크기 일치·카탈로그 kind=series 등록. 기록 `D:/raw/manifests/imports/merona-20261209/nodd_mirror.tsv` (12-09 14시대)
  - [ ] MERONA 체인 비교 자료(사용자 승인 12-09, 약 20 GB, 목록 `C:/codes/merona/resources/notes/GLOBAL_CHAIN_COMPARISON_SURVEY.md` 6절): GONG mrzqs 2019-08-18~10-31 1시간, ADAPT GONG 2020 하루 12:00, iSWA WSA R21.5 VEL·OUT, NCEI SWPC WSA-ENLIL bkg tar 2019-09~10·2021-09·2024-07, OMNI2 1h·COHO1HR·ICME 목록·iSWA cone timeline·Reading 저장소 data/. 받기 전 목록 크기가 추정의 1.5배를 넘으면 MERONA에 먼저 알림

- [x] **9. 드라이브 역할 정리: D·E·F는 데이터, G는 프로젝트 산출물, H는 임시 산출물** (4/4)
  - [x] AISFM Next: `F:/aisfm-next` 31,827개(229.4 GB)와 `E:/sdo_preprocess` 111,218개(402.6 GB)를 G:로, SHA-256 대조 뒤 원본 삭제 (AISFM Next `ebff623`, 12-09 02시대, E:에 `sdo`·`sdo_pointing`만 남음 확인)
  - [x] AISFM Anti-Hale: `F:/aisfm-antihale` 11,860개(89.6 GB)를 G:로, 전수 SHA-256 대조 뒤 원본 삭제 (Anti-Hale `b84b966`)
  - [x] PHOMAP: `F:/phomap`을 G:로 SHA-256 전수 대조 뒤 사용자가 삭제 (PHOMAP 알림 12-09)
  - [x] D·E·F에 HELIODATA 밖 폴더가 남지 않았는지 확인 (D: `raw`, E: `sdo`·`sdo_pointing`, F: 비어 있음, 12-09)

- [ ] **10. D: 정리** (3/5, 조사 산출물 `H:/heliodata/d-cleanup-20261209/`)
  - [x] 카탈로그 밖 폴더 조사: `legacy` 160.4 GB(PHOMAP·solres·heliodb·MERONA 캐시와 contact EUI), `archive/zenodo` 10.9 GB, `index`(silso, 빈 옛 카탈로그), 휴지통 129 B (12-09)
  - [x] 승인된 legacy·index 9,312개(100.69 GB) 삭제, contact EUI V00 19,408개(59.73 GB)만 남음(전후 파일 수·용량 대조). D: 여유 360 → 455 GB(11.4%) (12-09, `delete_log.tsv`)
  - [x] superseded 11,794개(67.37 GB) 삭제, 같은 이름 재발행은 이제 최신 것만 남김(`773aa68`, 사용자 결정 12-09). NRT 수집기 8개 12:41 새 코드로 재시작. D: 여유 522 GB(13.1%)
  - [ ] D:·E: SDO 겹침 66.5 GB(데이터 같고 헤더 서식만 다름): 카탈로그 분류를 맞춘 뒤 D: 사본 정리
  - [ ] `archive/zenodo`·`index/silso`·`sci/psp`(.cdf) 카탈로그 등재(MERONA 요청)

## 사용자 승인이 필요한 것 (11/12)

- [x] 수집 전환 시작: 승인되어 3번 진행 (12-08)
- [x] 전환 직후 정리, PHOMAP Site·MERONA EUV 뷰어 종료: 승인되어 4번 진행 (12-08)
- [x] phomap 수집 코드 정리안: 승인되어 PHOMAP이 목록 재확인 없이 진행 (12-08)
- [x] JSOC 요청 장부: 예외로 두지 않고 옮김 (12-08)
- [x] server75·sswm: 원격 서버 관리용이라 수집 대상 아님. 로컬 예약 작업 `FDL Solar Wind Tailnet Proxy`는 삭제 (12-08)
- [x] `E:/sdo`·`E:/sdo_pointing`: 옮기지 않고 그 자리에서 등록 (12-08)
- [x] 저장 드라이브: D·E·F를 데이터 전용으로, 큰 자료는 E:/F:에 (12-08). F:의 프로젝트 폴더는 G:로, 50 MB/s보다 빠르게 옮겨도 됨
- [x] D: 정리 목록(10번): legacy A·B·C1 삭제, contact EUI(C2)는 보존 (12-09)
- [ ] AISFM Next 자료(7번) 받기: 명세는 수집기 요구였고 다운로드 승인이 아님(AISFM Next 12-09). 무엇을 얼마나 받을지 승인하면 그만큼 받는다
- [x] 새 수집기 순서: AISFM Next 자료(7번, F:에 저장)부터 (12-09)
- [x] provider가 내린 NRT 파일(`withdrawn`, EUI 393·JSOC 580): 다시 받을 수 없으므로 목록 분모와 보고에서 뺀다 (12-09)
