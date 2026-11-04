import unittest
from pathlib import Path
from evaluation.crawl.tools import m7_candidates as mc


def rec(title, attachment="a.pdf", published_at="2026-05-01", board_id="54794", **extra):
    return mc.classify({"title": title, "attachment_name": attachment, "format": "PDF",
                        "published_at": published_at, "board_id": board_id, "post_id": "1",
                        "source_url": "https://example/x", **extra})


class ClassifyTest(unittest.TestCase):
    def test_title_stating_2026_is_eligible_but_still_needs_a_body_check(self):
        r = rec("2026학년도 1학기 방과후학교 강좌 안내")
        self.assertEqual((r["status"], r["target_academic_year"], r["year_evidence"]), ("ELIGIBLE", 2026, "title"))
        self.assertTrue(r["body_check_needed"])
        self.assertEqual(r["type"], "방과후학교")

    def test_publication_date_is_never_turned_into_the_applicable_year(self):
        r = rec("체육대회 일정 안내", published_at="2026-05-01")
        self.assertEqual((r["status"], r["target_academic_year"]), ("NEEDS_REVIEW", None))
        self.assertEqual(r["published_academic_year_hint"], 2026)  # a labelled hint only

    def test_year_in_semester_form_counts(self):
        self.assertEqual(rec("2026년 1학기 최소 성취수준 보장지도 안내")["status"], "ELIGIBLE")

    def test_other_year_only_is_excluded_for_dated_events_and_for_2027(self):
        self.assertEqual(rec("2025학년도 2학기 평가계획 안내")["reason_code"], "OTHER_YEAR_ONLY:2025")
        self.assertEqual(rec("2027학년도 전학년 교과용도서 목록")["reason_code"], "OTHER_YEAR_ONLY:2027")

    def test_a_2025_rule_may_still_apply_so_it_is_reviewed_not_excluded(self):
        r = rec("2025학년도 학교장 허가 교외체험학습 운영 안내", "2. 교외체험학습 규정 학부모 안내문.pdf", "2025-03-18")
        self.assertEqual((r["status"], r["type"]), ("NEEDS_REVIEW", "교외체험학습·출결"))
        self.assertTrue(r["reason_code"].startswith("RULE_OTHER_YEAR_VALIDITY_UNKNOWN"))

    def test_mixed_years_need_review(self):
        self.assertEqual(rec("2025학년도 선택과목 안내 2026학년도 수강신청")["status"], "NEEDS_REVIEW")

    def test_recruitment_personal_data_and_non_student_documents_are_excluded(self):
        for title, att, code in [
            ("기숙사 생활지도사 채용 공고", "공고.hwp", "RECRUITMENT"),
            ("2027학년도 교원 선발 공고", "공고문.pdf", "RECRUITMENT"),
            ("제8회 대회 최종 결과 발표", "최종 수상자 명단.pdf", "PII_RISK_NAME_LIST"),
            ("[졸업생] 수시모집 안내", "a.pdf", "NOT_STUDENT_GUIDANCE"),
            ("2026학년도 급식비 납부 안내", "a.pdf", "AGENTS_SCOPE_MEALS_TIMETABLE"),
            ("2026학년도 학생생활규정 개정 발의에 관한 의견 수렴", "초안.hwp", "DRAFT_NOT_IN_FORCE"),
        ]:
            with self.subTest(title=title):
                r = rec(title, att)
                self.assertEqual((r["status"], r["reason_code"]), ("EXCLUDED", code))
                self.assertFalse(mc.registrable(r))

    def test_parents_committee_notice_is_reviewed(self):
        self.assertEqual(rec("2026학년도 운영위원회 학부모위원 선출 공고")["reason_code"], "AUDIENCE_NOT_STUDENT")

    def test_unsupported_format_is_excluded_and_body_only_is_reviewed(self):
        self.assertEqual(rec("2026학년도 설문", "x.xlsx")["status"], "EXCLUDED")
        r = rec("2026학년도 2학기 방과후학교 수요조사 안내", "(첨부 없음 — 본문만 존재)")
        self.assertEqual((r["status"], r["reason_code"]), ("NEEDS_REVIEW", "BODY_ONLY_NO_ATTACHMENT"))

    def test_manifest_year_is_body_verified_evidence_and_null_year_rule_is_reviewed(self):
        r = rec("2026학년도 연간 학사일정", manifest_year=2026)
        self.assertEqual((r["year_evidence"], r["body_check_needed"]), ("manifest", False))
        rule = rec("학교(학생) 생활규정(6.26 개정)", "생활규정.pdf", "2025-06-26", manifest_year=None, board_id=None)
        self.assertEqual((rule["status"], rule["reason_code"], rule["type"]), ("NEEDS_REVIEW", "RULE_VALIDITY_UNCONFIRMED", "학생생활규정"))

    def test_login_board_snapshot_is_not_eligible_even_for_2026(self):
        r = rec("2026학년도 우정관 생활 안내", "(첨부 없음 — 본문만 존재)", manifest_year=2026, login_required=True)
        self.assertEqual(r["status"], "NEEDS_REVIEW")
        self.assertIn("LOGIN_REQUIRED_SOURCE", r["blockers"])

    def test_blockers_stop_registration_and_nothing_is_ever_automatic(self):
        scan = rec("2026년 1학기 최소 성취수준 보장지도 안내", hold_code="H-SCAN")
        self.assertEqual(scan["status"], "ELIGIBLE")
        self.assertIn("IMAGE_ONLY_PDF", scan["blockers"])
        self.assertFalse(mc.registrable(scan))
        clean = rec("2026학년도 1학기 방과후학교 강좌 안내")
        self.assertTrue(mc.registrable(clean))
        self.assertIs(clean["auto_register"], False)


class RepositoryDataTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not (mc.LIST_54793.is_file() and mc.SURVEY.is_file()):
            raise unittest.SkipTest("M7-3 inputs are not present")
        cls.records = mc.build()

    def test_no_record_is_automatically_registered(self):
        self.assertTrue(all(r["auto_register"] is False for r in self.records))

    def test_every_status_is_one_of_the_four(self):
        self.assertLessEqual({r["status"] for r in self.records}, {"ELIGIBLE", "NEEDS_REVIEW", "EXCLUDED", "MISSING"})

    def test_missing_is_recorded_per_type_without_substituting_another_year(self):
        missing = {r["type"]: r for r in self.records if r["status"] == "MISSING"}
        self.assertIn("취업·현장실습", missing)
        self.assertEqual(missing["취업·현장실습"]["reason_code"], "BOARD_NOT_QUERIED")
        for r in self.records:
            if r["type"] in missing and r["status"] == "ELIGIBLE":
                self.fail("a type with an ELIGIBLE document must not be MISSING")
        self.assertTrue(all(m["auto_register"] is False for m in missing.values()))

    def test_eligible_documents_state_2026(self):
        for r in self.records:
            if r["status"] == "ELIGIBLE":
                self.assertEqual(r["target_academic_year"], 2026)

    def test_nothing_collected_in_m7_2_is_registrable(self):
        # The five M7-2 posts (recruitment, promotion, 2027-only) must never become registration candidates.
        m7_2_posts = {"9828251", "9846883", "9847219", "9849295", "9855634"}
        collected = [r for r in self.records if r.get("collection_state") == "COLLECTED_M7_2" and r.get("post_id") in m7_2_posts]
        if not collected:
            self.skipTest("M7-2 store is not present")
        self.assertFalse(any(mc.registrable(r) for r in collected))
        for r in self.records:  # and a later, legitimate collection is a candidate only through the same gate
            if mc.registrable(r):
                self.assertEqual((r["status"], r["blockers"]), ("ELIGIBLE", []))

    def test_module_never_writes_corpus_or_index_files(self):
        source = Path(mc.__file__).read_text(encoding="utf-8")
        self.assertNotIn("write_text", source.replace("OUT.write_text", ""))
        self.assertNotIn("manifest.jsonl\").write", source)


if __name__ == "__main__":
    unittest.main()
