# PLAN
진행 중인 작업 계획. 지침이 아니며, 끝나면 지운다. (2026-12-09 18:35 KST 기준)
주 세션: HELIODATA 주 세션 5037af52-dfd4-4ca2-83c3-7c98a9a79bcb

목표: 다른 프로젝트가 요청하고 사용자가 HELIODATA에서 승인한 자료가 모두 카탈로그에 있고 요청한 세션에 경로를 알렸다. D:와 E:에 같은 SDO 관측이 두 벌 있지 않다. NRT 수집은 끊김 없이 돈다.

1. 드라이브 역할 정하기와 D: 정리 (4/8)
   - [x] `archive`·`index`·`legacy`는 남기고 빈 `superseded` 삭제
   - [x] `manifests` 정리 후보 확인: `phomap/sci`·`phomap/nrt/sta`는 상태 보고가 읽어 남김
   - [x] `sidc-eui/metadata.zip` 삭제
   - [ ] ▶ D:의 `map/`·`nrt/`를 F:/hot에 복사(NRT 운영 중, `manifests`는 루트 판별 위험으로 D:에 남김) — 독립 프로세스(scripts/move_to_ssd.py, 매시 :58~:10 쉼), 17:30→약 02:00, 진행 75/507 GB (15 %), 로그 `F:/hot/.move-20261209/`
   - [x] junction 너머 경로를 NRT 쓰기 검사가 받아들이게 고치고 시험 루트에서 리허설
   - [ ] NRT·카탈로그 멈춤, 바뀐 것만 다시 복사, junction 전환, 재시작, 다음 수집·정각 보고 확인
   - [ ] D: 옛 폴더 삭제와 전후 파일 수·용량 대조
   - [ ] D:·E: SDO 겹침 정리(이동 계획과 함께)
2. JSOC 받기 일원화와 헤더 정밀도 (4/6)
   - [x] 반올림이 생기는 곳 확인: 받은 뒤 헤더를 JSOC 목록 문자열로 덮어씀
   - [x] JSOC 저장소 파일에는 메타데이터가 없음을 확인
   - [x] 옛 SOLRES 방식 찾기: 목록 조회 `M=1`(최대 정밀도)에 내보내기 규칙으로 헤더 작성, 이메일·내보내기 없음, 결과물이 E:/sdo
   - [x] 그 방식을 HELIODATA JSOC 받기 하나로 옮기고(과학·요청·NRT), E: 파일과 바이트 대조로 합격 판정(hmi.M_720s 1건)
   - [ ] 이미 받은 D: JSOC 파일의 헤더만 교체 계획: 대상 수·시간 재기 (승인 필요: 실행)
   - [ ] 교체 실행과 데이터 블록 불변 대조
3. MERONA 체인 비교 자료 (1/9)
   - [x] 출처별 목록 크기 재기
   - [ ] 승인 전에 받은 파일 처리 (승인 필요: 남길지 지울지)
   - [ ] GONG mrzqs 2019-08-18~10-31 (승인 필요)
   - [ ] ADAPT GONG 2020 12:00 (승인 필요)
   - [ ] iSWA WSA GONG_Z 세 기간 (승인 필요)
   - [ ] iSWA WSA ADAPT/GONG 2020, 날마다 12:00에 가장 가까운 실행 (승인 필요)
   - [ ] NCEI WSA-ENLIL 배경 실행 세 기간 (승인 필요)
   - [ ] OMNI2 2019~2026 나머지와 COHO1HR (승인 필요)
   - [ ] 카탈로그 확인, MERONA(975e1e21)에 경로 알림
4. MERONA SBCross 재현 자료 (0/5)
   - [ ] Wind 3DP ELPD 1995~2026-09 목록 재고 받기 (승인 필요)
   - [ ] OMNI2 1시간 1995–2018 (승인 필요)
   - [ ] SBCross Zenodo 22078280 목록 (승인 필요: Zenodo에서 받기 또는 MERONA 사본 대조 등재)
   - [ ] SBCross 실시간 판 연결 시험과 받기 (승인 필요)
   - [ ] 카탈로그 확인, MERONA에 경로 알림
5. AISFM Next 남은 자료 (1/7)
   - [x] JPL Horizons SDO 2010-05-01~2026-12-08 시간별 벡터 연 1파일, 카탈로그 경로 알림
   - [ ] ▶ JSOC HMI 2022-03-08 07:00 TAI hmi.S_720s 24개(260.9 MB)·hmi.B_720s 27개(354.1 MB), phasemaps_extended phases 4개(1.3 MB)와 레코드 목록 1개를 F:/raw에 받기 — 이 세션, 18:35→약 19:00, 0/56
   - [ ] 카탈로그 확인, AISFM Next에 경로 알림
   - [ ] PHI-FDT L2 20220308T070009 bmag·binc·bazi·icnt·stokes 공개 여부와 크기 확인, 받기 (기다림: SOAR가 JSOC 터널 출구도 끊음. 터널은 NordVPN 앱과 따로 도는 OpenVPN이라 그 설정 위치 찾기)
   - [ ] PHI L2 bmag·binc·bazi·bamb·icnt 2022~ (기다림: AISFM Next 범위)
   - [ ] PHI LL02 icnt (기다림: AISFM Next 범위)
   - [ ] EIT·STEREO-B EUVI·LASCO 한 장면, 수집기 만들기 (기다림: AISFM Next 범위)
