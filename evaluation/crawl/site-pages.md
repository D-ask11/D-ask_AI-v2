# M7 학교 홈페이지 정적 페이지 수집 — 운영 메모와 알려진 한계

> 작업 기록(비정본)이다. manifest 필드·`source_type`의 의미는 `docs/evaluation/corpus-manifest-spec.md`가 소유하고, 정적 페이지를 `TXT`로 두는 결정은 ADR-013 §10.10이 소유한다. 도구: [`scripts/dsmhs_site.py`](../../scripts/dsmhs_site.py). 테스트: `tests/test_dsmhs_site.py`. 게시판 본문·첨부 수집(`dsmhs_posts.py`)과 별개이며 그 도구와 `permission-dsmhs.json`은 바꾸지 않았다.

## 흐름

```text
robots.txt → 사이트맵 + 메인 링크 → 분류(ALLOWED / 제외 사유) → discovery.json
→ (collect) 허용 페이지 3초 간격 GET → 페이지 정체성 검증 → 본문 추출 → NFC 정규화
→ 개인정보 검사(저장 전) → content SHA-256 → NEW / CHANGED / UNCHANGED → 로컬 저장소
```

- 모든 요청은 `doc_crawler.Fetcher`를 거친다(robots.txt, 3초 간격, 재시도, 같은 호스트 https 리다이렉트, 크기 제한). **허가 파일(`Permission`)을 쓰지 않으므로 robots.txt를 덮어쓸 수 없다.** `Fetcher.allows(url)`(읽기 전용, 이번에 추가)로 링크를 요청 전에 분류한다.
- 간격은 프로세스 사이에서도 지킨다: 마지막 요청 시각을 `.last-request`에 남겨 연달아 실행한 두 명령도 3초를 둔다. 요청 로그 `http-log.jsonl`에는 **요청 시작 시각**(`started_at`, 간격 규칙의 기준)과 응답 시각·상태·크기가 있고 본문은 없다.
- 저장소: `evaluation/crawl/dsmhs-pages-store/`(git 제외, `.gitignore`의 `evaluation/crawl/*-store/`).
  - `discovery.json` — 발견한 모든 링크의 URL, 메뉴 이름, 판정, 사유, robots.txt 사본과 SHA-256
  - `pages/{page_key}/post.json`, `v{n}/{content.txt,metadata.json}` — `PostStore`의 버전 규칙 그대로(임시 폴더 → rename → 읽기 검증 → `post.json`이 커밋 지점)
  - `raw/{sha[:2]}/{sha}.html` — 서버가 보낸 HTML 원본 바이트(내용 주소형). 개인정보 검사에 걸린 페이지는 텍스트도 원본도 저장하지 않는다.
  - `runs.jsonl`, `errors.jsonl`, `reviews.jsonl`(개인정보: 패턴 종류·개수만), `http-log.jsonl`
- `page_key = dsmhs-page-{m}` (`m` = 사이트 메뉴 번호). 저장소 키이며 manifest `document_id`가 아니다.

## 분류 규칙(`discovery.json`의 `status`)

| status | 뜻 |
| --- | --- |
| `ALLOWED` | robots.txt 허용 + 알려진 정적 페이지 레이아웃(`/sub/info.do`, `/greeting/view.do`, `/openMap/view.do`, `/schlHistNew/form.do`, `/minwon/info/tab.do`, `/open/info/tab.do`). 이것만 요청한다. |
| `ROBOTS_DISALLOWED` | `/boardCnts/`(게시판 목록·상세·`fileDown.do`)와 `/Search/` |
| `MENU_ACCESS_DENIED` | 메뉴 링크 자체가 "메뉴접근권한이 없습니다"(로그인 필요). URL이 없다. |
| `OUT_OF_CORPUS_SCOPE` | 급식·학사일정(AGENTS.md §3: 구조화 조회 데이터) |
| `SITE_POLICY_PAGE` | 개인정보처리방침, 이용약관, 저작권보호정책, 웹접근성, 영상정보처리 방침 |
| `ACCOUNT_OR_NAVIGATION` | 로그인, 회원가입, 홈, 사이트맵 |
| `EXTERNAL_HOST` | 다른 호스트 |
| `UNKNOWN_PATH_NOT_COLLECTED` | 알려지지 않은 경로(닫힌 실패) |

URL은 `s=dsmhs`를 명시하고 쿼리를 정렬하며 기본값 `lev=0`을 떼어 한 페이지가 한 항목이 되게 한다.

## 본문 추출과 검증

- 본문은 `div.subContent_body` 안에서 `h2#pageTitle`(제목, 본문에 넣지 않음) 뒤의 텍스트다. 메뉴·헤더·푸터·인쇄/공유 버튼·현재 위치 지도·`<caption>`(스크린리더용 "…표입니다")은 뺀다. 표는 한 행 한 줄, 셀은 ` | `(게시글 본문과 같은 형식). 소스의 줄바꿈 공백은 공백이다.
- **출처 검증(저장 전 필수):** 페이지 자신의 내비게이션에서 가장 깊은 "현재" 메뉴가 요청한 `m`과 같아야 한다. 3단계 메뉴는 부모와 자신을 모두 "현재"로 표시하므로 첫 항목이 아니라 **마지막** 항목을 본다. 내비게이션이 없으면 breadcrumb 끝이 제목과 같고 제목이 사이트맵 이름이어야 한다. 불일치는 `SOURCE_MISMATCH`로 저장하지 않는다. breadcrumb 경로(`학과소개 › 소프트웨어개발과 › 교육과정`)도 기록한다 — "교육과정", "직무", "교육 및 육성 목표"는 학과마다 제목이 같다.
- 본문 영숫자 40자 미만(이미지 전용, 위젯, 빈 페이지)은 `EMPTY_BODY`로 저장하지 않는다. 이미지 안의 글자는 OCR이 필요하며 이번 범위 밖이다.
- 다른 페이지와 본문 텍스트가 같으면 `DUPLICATE_CONTENT`로 다시 저장하지 않는다.
- 첨부 링크(PDF·HWP·HWPX, `fileDown.do`)는 **robots.txt가 그 파일 URL을 허용하고 같은 호스트일 때만** `doc_crawler.collect_attachment`로 받는다. 지금까지 만난 첨부는 모두 `/boardCnts/fileDown.do`라 요청하지 않았고 링크와 판정만 `metadata.json`의 `attachment_links`에 남는다.
- 발행일 없음: `published_at`은 항상 `null`이다. 수집 시각(`collected_at`)과 HTTP 상태는 있되, 지어낸 날짜는 없다. 변경 감지는 `content_sha256`(정규화한 제목+본문)이 기준이다.

## 이용 조건과 승인 (이용 조건은 아직 결정하지 않았다)

학교의 [저작권보호정책](https://dsmhs.djsch.kr/copyright.do)은 학교가 저작재산권 전부를 가진 저작물을 **공공누리(KOGL) 표시가 있는 것에 한해** 자유이용으로 두고, **표시가 없는 자료는 담당자와 사전 협의 후 이용**하라고 한다. 푸터는 "All rights reserved"이고, 수집한 모든 페이지에서 KOGL 표시를 찾지 못했다. 각 버전의 `metadata.json`에 `terms.status = NO_KOGL_MARKER_CONSULTATION_REQUIRED`가 있다(표시가 있으면 `KOGL_MARKER_FOUND_TYPE_UNVERIFIED` — 유형 확인은 사람이 한다).

- **`approve`는 사람이 준 이용 허락 기록 없이는 거부된다.** `--terms-granted-by`, `--terms-granted-on`(YYYY-MM-DD), `--terms-reference`가 모두 필요하고 기본값이 없다(도구가 만들어 주지 않는다). 기록은 승인 항목에 버전과 함께 남는다. 새 버전은 새 승인이 필요하다.
- **`export`는 승인된 버전만 내보내고 승인에 기록이 남아 있는지 다시 확인한다.** 없거나 원본 HTML이 `raw_sha256`과 다르면 닫힌 채 실패한다. 둘 다 네트워크 요청을 만들지 않는다.
- 지금 실제 18개는 승인 0건이다. 학교 담당자와의 협의 결과를 받기 전에는 승인·내보내기·운영 인덱싱을 하지 않는다. "수집도 보류"로 판단하면 저장소 폴더를 지우면 된다(`rm -r evaluation/crawl/dsmhs-pages-store`). `permission-dsmhs.json`(`verified=false`)과는 무관하다 — 그 파일은 robots.txt 제한을 넘는 요청에만 쓰이고 이 도구는 쓰지 않는다.

## 코퍼스에 반영하는 방식 (ADR-013 §10.10으로 결정됨)

정적 페이지의 본문 snapshot은 `source_type = TXT`, `source_attachment_name = null`이다(`corpus-manifest-spec.md` §4.1 "정적 웹페이지 snapshot"). HTML 인덱싱 파서는 없다.

```bash
.venv/bin/python -m scripts.dsmhs_site approve --store $S --page-key dsmhs-page-0102 --version 1 \
    --terms-granted-by "<누가>" --terms-granted-on <YYYY-MM-DD> --terms-reference "<기록 위치>"
.venv/bin/python -m scripts.dsmhs_site export --store $S --out <staging-dir>       # 저장소 밖(예: ~/dask-staging/)
```

`<staging-dir>`에는 `proposals.jsonl`, `raw/dsmhs-pages/{page_key}-v{n}.txt`(코퍼스 파일), `source-html/{page_key}-v{n}.html`(원본, 코퍼스 `raw/`로 옮기지 않는다)가 생긴다. `proposals.jsonl`의 `manifest_record`에는 `document_id`·`topic_slug`·`target_academic_year`·`supersedes`가 없다(`needs_human`) — 사람이 채우고 `corpus_tools validate`를 통과시킨다. `provenance`가 페이지 URL, breadcrumb, 수집 시각, 원본 HTML SHA-256·크기, 정규화 TXT SHA-256, 이용 허락 기록을 가진다. `published_at`은 `null`이다(페이지가 날짜를 보여 주지 않는다. 수집 시각은 게시일이 아니다).

- 서로 다른 정적 페이지는 서로 다른 `topic_slug`를 쓴다(M7: 날짜가 없어 시간으로 구별되지 않는다). 같은 페이지의 바뀐 내용은 새 record가 이전 record를 `supersedes`로 잇는다.
- 학과별로 제목이 같은 페이지("교육과정", "직무", "교육 및 육성 목표")는 `title`을 페이지 그대로 둔다. 구별은 `source_url`·`document_id`와 provenance의 breadcrumb이 한다. 검색에 제목·breadcrumb을 쓰는 방안은 ADR-013 §10.10 (7)에 검토만 적었고 적용하지 않았다.

## 알려진 한계

1. 제목은 `content.txt`에 없다(게시글 snapshot과 같은 규칙). 제목 단어로만 묻는 질의는 검색되지 않을 수 있다. 제목이 학과마다 같은 페이지가 있어 breadcrumb이 필요하다.
2. 개인정보 검사는 정규식(주민번호형, 휴대전화, 이메일)이다. 학교 대표 전화(042-…)는 걸리지 않는다. 이름·주소·이미지 속 정보는 찾지 못한다.
3. 이미지 전용 페이지(교육목표, 학교상징, DSM 소식지, 성장경로, 학교발전기금, 예결산정보)와 외부 폼 링크뿐인 페이지(입학설명회 참석 예약)는 텍스트가 없어 수집되지 않는다.
4. 각 페이지의 PDF 등 첨부와 게시판은 robots.txt가 막아 수집하지 않았다. 학교가 robots.txt를 바꾸거나 서면 허가가 확인되면 허가 파일(`verified`·`granted_by`·`granted_on`)을 사람이 채운 뒤에야 가능하며, 이 도구는 허가 파일을 받지 않는다(`dsmhs_posts`가 한다).
5. 증분 갱신 일정, 삭제 감지, 이미지 OCR, 표의 병합 셀은 하지 않는다.

## 실행

(승인·내보내기 명령은 위 "코퍼스에 반영하는 방식".)

```bash
S=evaluation/crawl/dsmhs-pages-store
.venv/bin/python -m scripts.dsmhs_site discover --store $S                    # robots.txt, sitemap, main → discovery.json (4 요청)
.venv/bin/python -m scripts.dsmhs_site collect  --store $S --limit 5 --menus 0102,0301,030203,0614,0111
.venv/bin/python -m scripts.dsmhs_site collect  --store $S --limit 40         # ALLOWED 전체(이미 있는 페이지는 UNCHANGED 확인)
.venv/bin/python -m scripts.dsmhs_site report   --store $S
.venv/bin/python -m pytest tests/test_dsmhs_site.py
```

파이프라인(정책 기반 자동 처리): [pipeline.md](pipeline.md)
