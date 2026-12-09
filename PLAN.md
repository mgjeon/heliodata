# PLAN

진행 중인 작업 계획. 지침이 아니며, 모두 끝나면 지운다.

## 지금 (2026-12-09 16:06 KST 기준)

- 하고 있는 일: 다운로드·이동·삭제 없음. 운영 중인 것은 NRT 수집기 8개, `Raw Catalog`, 매시 보고(상주 에이전트 `4e4c467e`)뿐이다. 주 세션은 `e8d25740`
- 기다리는 것:
  - 사용자: D:·E: SDO 겹침 66.5 GB 처리 방식(3번. 권장안은 D: JSOC 원본을 F:로 옮기는 것)
  - 사용자: MERONA 자료 다운로드 출처별 승인(2·5번)과 승인 전에 받은 477개 2.03 GB 처리
  - AISFM Next(`344f08e9`): 4번 범위
- 남은 일: 2번 MERONA 체인 비교(승인 기다림), 3번 SDO 겹침, 4번 AISFM Next 자료, 5번 SBCross 재현 자료(승인 기다림)
- 바로 다음: 3번 방식이 정해지면 목록과 근거를 만들어 승인을 받는다. 옮기는 방식이면 `sci_archive.mark_held`가 `f-raw/` 경로도 보유로 보게 먼저 고친다

## 다 끝난 뒤의 모습

- 다른 프로젝트(MERONA, AISFM Next)가 요청해 승인된 자료가 모두 HELIODATA 카탈로그(`D:/raw/manifests/raw-catalog.sqlite3`)에 있고, 요청한 세션에 경로를 알렸다. 새 자료는 F:(`D:/raw/f-raw` junction)에 있다.
- D:와 E:에 같은 SDO 관측이 두 벌 있지 않다.
- NRT 수집(예약 작업 `HELIODATA NRT 1~8`, `Raw Catalog`, `NRT status report`, 상주 에이전트 `4e4c467e`)은 끊김 없이 돈다.

## 할 일 (2/21)

- [x] **1. 새 주 세션으로 인계** (1/1)
  - [x] 15:21 이후 Claude 개인 계정 `claude-opus-5-5` medium으로 새 HELIODATA 주 세션을 열고 2·3번을 넘긴다(사용자 승인 12-09). MERONA `318514c4`·AISFM Next `344f08e9`·상주 에이전트 `4e4c467e`에 새 주소 알림 (새 주 세션 `e8d25740`, 15:22 알림 완료)
- [ ] **2. MERONA 체인 비교 자료** (1/8, 사용자 승인 기다림. MERONA 쪽 승인은 요청 근거일 뿐이다. 승인 전에 받던 것은 12-09 15:41에 모두 멈췄다. 저장은 F:, 목록 출처는 `C:/codes/merona/resources/notes/GLOBAL_CHAIN_COMPARISON_SURVEY.md` 6절, 받은 파일 목록은 `H:/heliodata/merona-chain-20261209/received-files.tsv`)
  - [x] 출처별 목록 개수·용량 재기(12-09): 모두 MERONA 추정의 1.5배 안. 받는 코드는 `heliodata.on_demand`(`GONG-zqs`, `ADAPT-gong-noon`)와 `heliodata.series`(`ccmc-wsa`, `ncei-wsaenlil-bkg`, `omni2-hourly`, `coho1hr`, `icme-lists`, `iswa-enlil-timeline`, `reading-td-wind`)
  - [ ] GONG `mrzqs` 2019-08-18~10-31, 1시간 간격: 1,758개 0.43 GB. 받은 것 429개 0.10 GB와 0바이트 `.part` 3개(`F:/raw/map/gong/mrzqs/2019/`)
  - [ ] ADAPT GONG 2020, 날마다 12:00 파일: 366개 1.15 GB(1개는 이미 보유). 받은 것 없음
  - [ ] CCMC iSWA WSA R21.5 `WSA_VEL`·`WSA_OUT` GONG_Z(5.X 2019-09~10, 5.4 2024-07, 6 2026-01): 4,650개 1.83 GB. 받은 것 없음
  - [ ] CCMC iSWA WSA5.X R21.5 ADAPT/GONG 2020-04-30~12-31: 날마다 12:00에 가장 가까운 실행(같은 거리면 이른 쪽)의 R000~R011, 5,664개 2.2 GB. MERONA가 이 규칙에 동의했고 2021-09는 뺐다. 실행 시각은 파일 이름에 있다. 아직 코드 없음, 받은 것 없음
  - [ ] NCEI SWPC WSA-ENLIL `swpc_wsaenlil_bkg` tar.gz(2019-09-10~10-18, 2021-09, 2024-07): 97개 14.27 GB. 받은 것 13개 1.89 GB(`F:/raw/series/ncei/swpc-wsaenlil-bkg/2019/09/`)
  - [ ] 작은 자료(합계 약 0.1 GB). 받은 것: OMNI2 1시간 2019~2026 16개 중 10개 16 MB, ICME 목록 3개(ICMECAT v23 csv·header, Richardson–Cane 표), iSWA wsa-enlil-cone timeline 2019-09~10 7개 0.9 MB, Reading `Time-dependent_solar_wind` `data/` 15개 13 MB. COHO1HR(STEREO-A 2019~2026, PSP 2021·2024-07, SolO 2021-09~10·2024-07)는 받은 것 없음
  - [ ] 카탈로그 등재 확인과 MERONA에 경로(kind·provider·observation) 알림
- [ ] **3. D:·E: SDO 겹침 정리** (0/3, D: 여유 522 GB, 13.1%)
  - [ ] 카탈로그 분류 맞추기: `E:/sdo`(e-sdo) 행도 JSOC 계열 이름(`M_720s`, `B_720s`, `lev1_euv_12s/<파장>`, synoptic)으로 찾히게 해, D: 사본을 지워도 조회와 "이미 보유" 판단이 바뀌지 않게 한다. 주의(12-09 확인): 동기화는 바뀐 파일만 다시 분류하므로 분류 열만 고치는 기능이 필요하다. 지우기 전에 이름만 바꾸면 PHOMAP `input_holdings.hmi_los_records`가 D:·E: 두 행을 함께 읽어 중복되고, PHOMAP `hipft_map`은 파일 이름 `hmi.M_720s.%`로 걸러 E: 파일(`hmi_los.fits`, 헤더 서식도 다름)을 못 찾는다. 분류 변경과 D: 삭제를 함께 하고 PHOMAP과 먼저 맞춘다
  - [ ] 겹치는 D: 사본 목록(SDO 4,420쌍 61.1 GB, synoptic 432쌍 5.4 GB, 데이터 블록 같고 헤더 서식만 다름; polfil 1쌍은 데이터도 다름)과 근거를 만들어 승인받기
  - [ ] 승인된 것만 지우고 전후 파일 수·용량·SHA 대조
- [ ] **4. AISFM Next 남은 자료** (0/3, AISFM Next가 사용자와 범위를 정해 승인받은 뒤에만 받는다)
  - [ ] PHI L2 bmag·binc·bazi·bamb·icnt 2022~(코드 있음, SOAR가 이 PC 연결을 리셋해 목록 못 만듦, 원인 미확인)
  - [ ] PHI LL02 icnt(SOAR 코드 있음, MPS `PHI_LL` 없음)
  - [ ] EIT L1 171·195·304(VSO), STEREO-B EUVI 195(SSC), LASCO C2·C3 2012-03-08 한 장면(수집기 없음)
- [ ] **5. MERONA SBCross 정답 목록 재현 자료** (0/6, 사용자 승인 기다림, MERONA PLAN 6번 요청 12-09, 아직 실측 전이라 수치는 MERONA 추정)
  - [ ] 승인되면 목록 개수·용량 실측. 추정의 1.5배를 넘으면 받기 전에 다시 묻는다
  - [ ] Wind 3DP `WI_ELPD_3DP` 일별 CDF 1995-01-01~2026-09-28(SPDF `wind/3dp/3dp_elpd/`): 약 11,600개 7.5 GB, `F:/raw/series/spdf/wind-3dp-elpd/`
  - [ ] OMNI2 1시간 `OMNI2_H0_MRG1HR` 1995–2018: 약 50개 0.1 GB, 2번 OMNI2와 같은 폴더
  - [ ] SBCross 정적 목록 Zenodo 22078280 `event_summary_v3_19082026.csv`(118 KB): Zenodo에서 받거나, MERONA 사본 `G:/merona/evidence/sbcross_zenodo_22078280`을 Zenodo 체크섬과 대조해 `F:/raw/archive/zenodo/22078280/`에 등재
  - [ ] SBCross 실시간 판 `https://sbcross.helsinki.fi`: 연결 가능 여부 미확인(MERONA PC는 실패)
  - [ ] 카탈로그 등재 확인과 MERONA에 경로 알림

## 사용자 승인이 필요한 것 (2/15)

- [x] 빈 `D:/raw/superseded` 폴더 삭제(12-09 승인): 파일 0개, 빈 폴더 24개를 지웠다(`H:/heliodata/d-cleanup-20261209/rm_superseded_log.tsv`). `archive`·`index`·`legacy`(contact EUI)는 남긴다. D: 여유 목표는 정하지 않았다
- [x] JPL Horizons SOHO 17개·STEREO-B 5개 37 MB(`bcbbc57`, AISFM Next 요청만으로 받음): 12-09 사후 승인, 남긴다
- [ ] D:·E: SDO 겹침의 D: 사본 삭제(3번): 목록을 승인하면 그 항목만 지운다
- [ ] AISFM Next 남은 자료(4번) 범위: AISFM Next가 정해 승인을 받아 오면 그만큼 받는다
- [ ] 승인 전에 받은 파일 477개 2.03 GB(2번, F:)와 0바이트 `.part` 3개: 남기면 카탈로그 등재를 확인하고, 지우라고 하면 목록대로 지운다
- [ ] 2번 GONG mrzqs 2019-08-18~10-31: 남은 1,329개 약 0.33 GB를 받는다
- [ ] 2번 ADAPT GONG 2020 12:00: 365개 1.15 GB를 받는다
- [ ] 2번 iSWA WSA GONG_Z 세 기간: 4,650개 1.83 GB를 받는다
- [ ] 2번 iSWA WSA ADAPT/GONG 2020: 12:00에 가장 가까운 실행 규칙을 구현하고 5,664개 2.2 GB를 받는다
- [ ] 2번 NCEI WSA-ENLIL bkg: 남은 84개 약 12.4 GB를 받는다
- [ ] 2번 작은 자료: OMNI2 2019~2026 남은 6개와 COHO1HR 세 우주선(약 0.1 GB 이하)을 받는다
- [ ] 5번 Wind 3DP ELPD 1995~2026-09: 목록을 실측하고 추정(7.5 GB) 1.5배 안이면 받는다
- [ ] 5번 OMNI2 1시간 1995–2018: 약 50개 0.1 GB를 받는다
- [ ] 5번 SBCross Zenodo csv: Zenodo에서 받을지, MERONA G: 사본을 체크섬 대조해 등재할지 정한다
- [ ] 5번 SBCross 실시간 판: 연결을 시험하고 되면 받는다
