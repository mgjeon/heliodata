# PLAN

진행 중인 작업 계획. 지침이 아니며, 모두 끝나면 지운다.

## 다 끝난 뒤의 모습

- 다른 프로젝트(MERONA, AISFM Next)가 요청해 승인된 자료가 모두 HELIODATA 카탈로그(`D:/raw/manifests/raw-catalog.sqlite3`)에 있고, 요청한 세션에 경로를 알렸다. 새 자료는 F:(`D:/raw/f-raw` junction)에 있다.
- D:와 E:에 같은 SDO 관측이 두 벌 있지 않다.
- NRT 수집(예약 작업 `HELIODATA NRT 1~8`, `Raw Catalog`, `NRT status report`, 상주 에이전트 `4e4c467e`)은 끊김 없이 돈다.

## 할 일 (2/14)

- [x] **1. 새 주 세션으로 인계** (1/1)
  - [x] 15:21 이후 Claude 개인 계정 `claude-opus-5-5` medium으로 새 HELIODATA 주 세션을 열고 2·3번을 넘긴다(사용자 승인 12-09). MERONA `318514c4`·AISFM Next `344f08e9`·상주 에이전트 `4e4c467e`에 새 주소 알림 (새 주 세션 `e8d25740`, 15:22 알림 완료)
- [ ] **2. MERONA 체인 비교 자료** (1/7, 사용자 승인 12-09, 약 20 GB, F:에 저장, 목록 `C:/codes/merona/resources/notes/GLOBAL_CHAIN_COMPARISON_SURVEY.md` 6절)
  - [x] 출처별 목록 개수·용량 재기(12-09 15:40): 모두 1.5배 안. GONG 1,758개 0.43 GB, ADAPT 366개 1.15 GB, WSA GONG_Z 4,650개 1.83 GB, NCEI 97개 14.27 GB, 작은 자료 약 0.1 GB. 받는 코드: `heliodata.on_demand`(`GONG-zqs`, `ADAPT-gong-noon`)와 `heliodata.series`(`ccmc-wsa`, `ncei-wsaenlil-bkg`, `omni2-hourly`, `coho1hr`, `icme-lists`, `iswa-enlil-timeline`, `reading-td-wind`), 모두 F:
  - [ ] GONG `mrzqs` 2019-08-18~10-31, 1시간 간격(약 1,800개, 0.45 GB)
  - [ ] ADAPT GONG 2020, 하루 1회 12:00 파일만(366개, 1.1 GB)
  - [ ] CCMC iSWA WSA `R21.5` `WSA_VEL`·`WSA_OUT`(약 7,000개, 2.5~3 GB): 5.X GONG_Z 2019-09~10, 5.X ADAPT/GONG 2020(MERONA 답 기다림: iSWA 보관은 2020-04-30~2021-08뿐이고 12:00 실행이 드묾. 제안은 날마다 12:00에 가장 가까운 실행 × R000~R011, 5,664개 2.2 GB; 2021-09 R000은 없음), 5.4 GONG_Z 2024-07, 6 GONG_Z 2026-01
  - [ ] NCEI SWPC WSA-ENLIL 2D `swpc_wsaenlil_bkg` tar.gz: 2019-09-10~10-18, 2021-09, 2024-07(약 100개, 15 GB)
  - [ ] 작은 자료(1 GB 이하): OMNI2 1시간 2019~2026, COHO1HR(STEREO-A 2019~2026, PSP 2021·2024-07, SolO 2021-09~10·2024-07), Richardson–Cane ICME·Helio4Cast ICMECAT, iSWA wsa-enlil-cone timeline 2019-09~10, Reading `Time-dependent_solar_wind` `data/` 15개
  - [ ] 카탈로그 등재 확인과 MERONA에 경로(kind·provider·observation) 알림
- [ ] **3. D:·E: SDO 겹침 정리** (0/3, D: 여유 522 GB, 13.1%)
  - [ ] 카탈로그 분류 맞추기: `E:/sdo`(e-sdo) 행도 JSOC 계열 이름(`M_720s`, `B_720s`, `lev1_euv_12s/<파장>`, synoptic)으로 찾히게 해, D: 사본을 지워도 조회와 "이미 보유" 판단이 바뀌지 않게 한다. 주의(12-09 확인): 동기화는 바뀐 파일만 다시 분류하므로 분류 열만 고치는 기능이 필요하다. 지우기 전에 이름만 바꾸면 PHOMAP `input_holdings.hmi_los_records`가 D:·E: 두 행을 함께 읽어 중복되고, PHOMAP `hipft_map`은 파일 이름 `hmi.M_720s.%`로 걸러 E: 파일(`hmi_los.fits`, 헤더 서식도 다름)을 못 찾는다. 분류 변경과 D: 삭제를 함께 하고 PHOMAP과 먼저 맞춘다
  - [ ] 겹치는 D: 사본 목록(SDO 4,420쌍 61.1 GB, synoptic 432쌍 5.4 GB, 데이터 블록 같고 헤더 서식만 다름; polfil 1쌍은 데이터도 다름)과 근거를 만들어 승인받기
  - [ ] 승인된 것만 지우고 전후 파일 수·용량·SHA 대조
- [ ] **4. AISFM Next 남은 자료** (0/3, AISFM Next가 사용자와 범위를 정해 승인받은 뒤에만 받는다)
  - [ ] PHI L2 bmag·binc·bazi·bamb·icnt 2022~(코드 있음, SOAR가 이 PC 연결을 리셋해 목록 못 만듦, 원인 미확인)
  - [ ] PHI LL02 icnt(SOAR 코드 있음, MPS `PHI_LL` 없음)
  - [ ] EIT L1 171·195·304(VSO), STEREO-B EUVI 195(SSC), LASCO C2·C3 2012-03-08 한 장면(수집기 없음)

## 사용자 승인이 필요한 것 (0/2)

- [ ] D:·E: SDO 겹침의 D: 사본 삭제(3번): 목록을 승인하면 그 항목만 지운다
- [ ] AISFM Next 남은 자료(4번) 범위: AISFM Next가 정해 승인을 받아 오면 그만큼 받는다
