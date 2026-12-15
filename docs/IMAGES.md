# EUV와 백색광 원본 조회·수집

[공통 사용법](USAGE.md)의 승인 목록, 중복 방지, 저장 경로와 읽기 규칙이 적용된다.

`heliodata.lookup.image_candidates(instrument, start, stop)`는 읽기 전용 카탈로그에서 조회한 후보 경로를 돌려준다. 자료 배치별 날짜 범위를 넉넉히 잡으므로 최종 선택은 FITS 헤더의 노출 시작 시각으로 한다. `heliodata.lookup.held_names(names)`는 이름이 고유한 원본 중 카탈로그의 현재 항목에 실제 파일이 있는 이름을 반환한다.

공급자 목록은 `collect --plan images`로 조회한다. UTC 시작을 포함하고 끝을 제외하며 한 번에 최대 48시간이다. 카탈로그에 보관된 과거 SECCHI·LASCO 요약 파일을 우선 읽고, 필요한 목록은 승인된 공급자에서 읽는다.

```powershell
uv run --project C:/codes/heliodata --locked --no-sync python -m heliodata.collect --by merona --plan images aia --quantity rate --start 2026-06-29T20:00 --stop 2026-06-29T20:01
```

| 기기 | 원본 목록 | `--quantity`에 따른 보정 후보 |
|---|---|---|
| `aia` | JSOC Level 1 EUV 193 Å, QUALITY 0 | `rate` |
| `euvi` | SECCHI-A 195 Å, 2048² | `flux`에 평탄장 |
| `cor2` | SECCHI-A 2048², 같은 UTC 시간대 95초 안의 0°·120°·240° 묶음 | `pb`·`total`에 비네팅, `corr`에 비네팅과 각도별 월 최소 배경, `tb`에 pTBr |
| `c2` | LASCO Level 0.5 Orange/Clear, 1024² | `rate`는 원본, `tb`·`diff`에는 자세별 월 최소 배경 |

JSON의 `records`는 목록상의 근사 시각 `utc`와 파일명 배열 `files`로 구성된다. `auxiliary`는 보정 후보, `held`는 보유 파일명이다. `warnings`에 누락된 궤도력 또는 월 최소 배경이 표시될 수 있다. 배경의 실제 보간 대상과 롤 자세는 사용 프로젝트가 FITS 헤더에서 확인한다.

수집하려면 동일한 요청에서 `--plan`을 빼고 끝에 `--select`와 원하는 파일명을 공백으로 구분해 적는다. 필요한 보정 파일명도 명시한다. 공급자 목록에 없는 파일은 거부하고, 이미 보유한 파일은 다시 받지 않는다. 마지막 출력 줄의 JSON에서 `held`에 선택한 이름이 모두 있는지 확인한다. 목록 조회와 원본 수집만 수행하며 합성이나 보정 계산은 하지 않는다.
