"""Normalization upgrades and core-name (prefix-stripped) fuzzy matching.

Covers the fixes derived from the batch-run log analysis:

1. Bare Hebrew abbreviation expansion ("סמ אורן" -> "סמטת אורן",
   "שכ נתיב האבות" -> "שכונת נתיב האבות") — the LAMAS style writes
   abbreviations without a geresh.
2. Hebrew/Arabic punctuation folding: geresh ׳ vs ASCII ', gershayim ״ vs
   ASCII ", the maqaf ־, niqqud and Arabic-Indic digits.
3. Core-name scoring in ``find_fuzzy_candidates``: street-type prefixes are
   stripped before a second fuzzy pass, with safeguards (exact match wins
   ties, cross-id core ties demote to NEEDS_AI, settlement pseudo-records
   never participate in the core boost).
"""

import unittest

import pandas as pd

from normalization import (
    build_lamas_aliases,
    find_fuzzy_candidates,
    normalize_street_name,
    strip_street_prefix,
)


class TestBareAbbreviations(unittest.TestCase):
    """Abbreviations written without a geresh — the common LAMAS form."""

    def test_sam_without_geresh_expands_to_samtat(self):
        # From the log: אלישמע LAMAS "סמ אורן"..."סמ תמר" stayed unmatched.
        self.assertEqual(normalize_street_name("סמ אורן"), "סמטת אורן")
        self.assertEqual(normalize_street_name("סמ חרוב"), "סמטת חרוב")

    def test_sam_with_geresh_and_period_still_expands(self):
        self.assertEqual(normalize_street_name("סמ' אורן"), "סמטת אורן")
        self.assertEqual(normalize_street_name("סמ. אורן"), "סמטת אורן")
        self.assertEqual(normalize_street_name("סמט' אורן"), "סמטת אורן")

    def test_shchuna_prefix_expands(self):
        # From the log: אלעזר LAMAS "שכ נתיב האבות" stayed unmatched.
        self.assertEqual(
            normalize_street_name("שכ נתיב האבות"), "שכונת נתיב האבות"
        )
        self.assertEqual(
            normalize_street_name("שכ' נתיב האבות"), "שכונת נתיב האבות"
        )
        self.assertEqual(
            normalize_street_name("שכ. נתיב האבות"), "שכונת נתיב האבות"
        )

    def test_rechov_and_kikar_bare_expansion(self):
        self.assertEqual(normalize_street_name("רח הרצל"), "רחוב הרצל")
        self.assertEqual(normalize_street_name("כי המדינה"), "כיכר המדינה")
        self.assertEqual(normalize_street_name("ככר המדינה"), "כיכר המדינה")
        self.assertEqual(normalize_street_name("פרופ' שור"), "פרופסור שור")
        self.assertEqual(normalize_street_name("א.ד.גורדון"), "אד גורדון")
        self.assertEqual(normalize_street_name("ש.י. עגנון"), "שי עגנון")

    def test_re_and_dar_are_not_expanded(self):
        # "ר" may mean רבי and "דר" may mean ד"ר — never force-expand them.
        self.assertEqual(
            normalize_street_name("ר' אליעזר בן יעקב"), "ר אליעזר בן יעקב"
        )
        self.assertEqual(normalize_street_name("דר הרצל"), "דר הרצל")

    def test_full_words_are_not_touched(self):
        self.assertEqual(normalize_street_name("רחובות העיר"), "רחובות העיר")
        self.assertEqual(normalize_street_name("שדרות רוטשילד"), "שדרות רוטשילד")
        self.assertEqual(normalize_street_name("סמטת אורן"), "סמטת אורן")


class TestUnicodeFolding(unittest.TestCase):
    """Both data sources must converge to one canonical spelling."""

    def test_hebrew_and_ascii_geresh_converge(self):
        # From the log: אסד/אעבלין OSM used ׳ while LAMAS uses '.
        self.assertEqual(normalize_street_name("אלג׳בל"), "אלגבל")
        self.assertEqual(normalize_street_name("אלג׳בל"), normalize_street_name("אלג'בל"))

    def test_hebrew_and_ascii_gershayim_converge(self):
        # From the log: אלעד LAMAS "הב\"ח".
        self.assertEqual(normalize_street_name("הב״ח"), "הבח")
        self.assertEqual(normalize_street_name("הב״ח"), normalize_street_name('הב"ח'))

    def test_rabbi_name_converges_across_quote_styles(self):
        # From the log: אלעד LAMAS "ר' אליעזר בן יעקב" unmatched.
        self.assertEqual(
            normalize_street_name("ר׳ אליעזר בן יעקב"),
            normalize_street_name("ר' אליעזר בן יעקב"),
        )

    def test_hebrew_maqaf_becomes_space(self):
        # From the log: אסד OSM "א־סלאם".
        self.assertEqual(normalize_street_name("א־סלאם"), "א סלאם")

    def test_niqqud_removed(self):
        self.assertEqual(
            normalize_street_name("רַחוב הַנֶּבִיאִים"), "רחוב הנביאים"
        )

    def test_arabic_indic_digits_fold(self):
        # From the log: אסיף OSM "١٠٠".
        self.assertEqual(normalize_street_name("١٠٠"), "100")

    def test_arabic_letters_fold(self):
        self.assertEqual(normalize_street_name("أبو النمر"), "ابو النمر")
        self.assertEqual(
            normalize_street_name("أبو النمر"), normalize_street_name("ابو النمر")
        )


class TestStripStreetPrefix(unittest.TestCase):
    def test_single_and_repeated_prefixes(self):
        # Stripping is repeated by design: every leading street-type word goes.
        self.assertEqual(strip_street_prefix("סמטת אורן"), "אורן")
        self.assertEqual(strip_street_prefix("משעול סייפן"), "סייפן")
        self.assertEqual(strip_street_prefix("מבוא דולב"), "דולב")
        self.assertEqual(strip_street_prefix("מבואות חרמון"), "מבואות חרמון")
        self.assertEqual(strip_street_prefix("דרך נתיב האבות"), "האבות")
        self.assertEqual(strip_street_prefix("שכונת נתיב האבות"), "האבות")
        self.assertEqual(strip_street_prefix("נתיב האבות"), "האבות")
        self.assertEqual(strip_street_prefix("הרצל"), "הרצל")
        self.assertEqual(strip_street_prefix(""), "")

    def test_pipeline_shares_the_same_strip_logic(self):
        # The AI gate in pipeline.py must strip exactly like the fuzzy stage.
        from pipeline import _core_wratio

        self.assertEqual(_core_wratio("סמ אורן", "אורן"), 100.0)
        self.assertEqual(_core_wratio("משעול סייפן", "סייפן"), 100.0)
        self.assertEqual(_core_wratio("מבוא דולב", "דולב"), 100.0)


def _run_match(osm_names, lamas_rows, city=None):
    osm_gdf = pd.DataFrame(
        {
            "osm_id": [f"osm-{i}" for i in range(len(osm_names))],
            "normalized_name": osm_names,
        }
    )
    lamas_df = pd.DataFrame(lamas_rows)
    if city:
        osm_gdf["city"] = city
        lamas_df["city"] = city
    return find_fuzzy_candidates(osm_gdf, lamas_df).set_index("osm_id")


class TestCoreNameMatching(unittest.TestCase):
    """Streets that differ only by their street-type word now match."""

    def test_plain_name_matches_alley_record(self):
        # From the log: אלישמע OSM "אורן"-like names vs LAMAS "סמ אורן".
        normalized = normalize_street_name("סמ אורן")  # -> "סמטת אורן"
        result = _run_match(
            ["אורן"],
            [
                {
                    "LAMAS_id": "101",
                    "LAMAS_name": "סמ אורן",
                    "normalized_name": normalized,
                }
            ],
        )
        row = result.iloc[0]
        self.assertEqual(row["status"], "CONFIDENT")
        self.assertEqual(row["best_LAMAS_id"], "101")
        self.assertEqual(row["best_score"], 100.0)

    def test_mishol_matches_plain_name(self):
        # From the log: אלפי מנשה "משעול סייפן" vs "סייפן".
        result = _run_match(
            ["משעול סייפן"],
            [{"LAMAS_id": "101", "LAMAS_name": "סייפן", "normalized_name": "סייפן"}],
        )
        self.assertEqual(result.iloc[0]["status"], "CONFIDENT")

    def test_neighborhood_record_matches_street(self):
        # From the log: אלעזר "דרך נתיב האבות" vs "שכ נתיב האבות".
        result = _run_match(
            ["דרך נתיב האבות"],
            [
                {
                    "LAMAS_id": "101",
                    "LAMAS_name": "שכ נתיב האבות",
                    "normalized_name": "שכונת נתיב האבות",
                }
            ],
        )
        self.assertEqual(result.iloc[0]["status"], "CONFIDENT")

    def test_exact_match_preferred_over_core_match(self):
        # "ירושלים" must go to the exact "ירושלים" record, not to
        # "שדרות ירושלים" whose core name is also "ירושלים".
        result = _run_match(
            ["ירושלים"],
            [
                {"LAMAS_id": "10", "LAMAS_name": "שדרות ירושלים", "normalized_name": "שדרות ירושלים"},
                {"LAMAS_id": "20", "LAMAS_name": "ירושלים", "normalized_name": "ירושלים"},
            ],
        )
        row = result.iloc[0]
        self.assertEqual(row["status"], "CONFIDENT")
        self.assertEqual(row["best_LAMAS_id"], "20")
        self.assertEqual(row["best_score"], 100.0)

    def test_core_tie_across_ids_is_demoted_to_needs_ai(self):
        # "הרצל" core-matches both "שדרות הרצל" and "רחוב הרצל" — genuinely
        # ambiguous, so it must not be approved without AI/review.
        result = _run_match(
            ["הרצל"],
            [
                {"LAMAS_id": "10", "LAMAS_name": "שדרות הרצל", "normalized_name": "שדרות הרצל"},
                {"LAMAS_id": "20", "LAMAS_name": "רחוב הרצל", "normalized_name": "רחוב הרצל"},
            ],
        )
        row = result.iloc[0]
        self.assertEqual(row["status"], "NEEDS_AI")

    def test_core_tie_alley_vs_street_resolves_using_osm_highway(self):
        # A bare OSM footway ("י\"ט") tying between "סמטה יט" and "רח יט" resolves
        # automatically to the alley record (and vice versa for a residential road).
        osm = pd.DataFrame(
            {
                "osm_id": ["1", "2"],
                "osm_name": ['י"ט', 'י"ט'],
                "normalized_name": ["יט", "יט"],
                "highway": ["footway", "footway"],
            }
        )
        lamas = pd.DataFrame(
            [
                {"LAMAS_id": "213", "LAMAS_name": "סמטה יט", "normalized_name": "סמטה יט"},
                {"LAMAS_id": "318", "LAMAS_name": "רח יט", "normalized_name": "רח יט"},
            ]
        )
        res = find_fuzzy_candidates(osm, lamas)
        self.assertEqual(res.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res.iloc[0]["best_LAMAS_id"], "213")
        self.assertEqual(res.iloc[0]["best_score"], 100.0)

        osm_road = osm.assign(highway="residential")
        res_road = find_fuzzy_candidates(osm_road, lamas)
        self.assertEqual(res_road.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_road.iloc[0]["best_LAMAS_id"], "318")

    def test_core_tie_with_a_fully_confident_candidate_is_resolved(self):
        # The exact "נתיב האבות" record is fully confident; the stripped tie
        # with "דרך נתיב האבות" must not demote it.
        result = _run_match(
            ["נתיב האבות"],
            [
                {"LAMAS_id": "10", "LAMAS_name": "דרך נתיב האבות", "normalized_name": "דרך נתיב האבות"},
                {"LAMAS_id": "20", "LAMAS_name": "נתיב האבות", "normalized_name": "נתיב האבות"},
            ],
        )
        row = result.iloc[0]
        self.assertEqual(row["status"], "CONFIDENT")
        self.assertEqual(row["best_LAMAS_id"], "20")

    def test_mevo_matches_bare_name_and_prefix_swaps(self):
        # Kokhav Yair "מבוא דולב" vs LAMAS "דולב".
        res_bare = _run_match(
            ["מבוא דולב"],
            [{"LAMAS_id": "103", "LAMAS_name": "דולב", "normalized_name": "דולב"}],
        )
        self.assertEqual(res_bare.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_bare.iloc[0]["best_LAMAS_id"], "103")
        self.assertEqual(res_bare.iloc[0]["best_score"], 100.0)

        # Reverse direction: bare OSM "אבני החושן" vs LAMAS "מבוא אבני החושן".
        res_rev = _run_match(
            ["אבני החושן"],
            [{"LAMAS_id": "121", "LAMAS_name": "מבוא אבני החושן", "normalized_name": "מבוא אבני החושן"}],
        )
        self.assertEqual(res_rev.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_rev.iloc[0]["best_LAMAS_id"], "121")
        self.assertEqual(res_rev.iloc[0]["best_score"], 100.0)

        # Prefix swap: "מבוא גושן" vs LAMAS "משעול גושן".
        res_swap = _run_match(
            ["מבוא גושן"],
            [{"LAMAS_id": "353", "LAMAS_name": "משעול גושן", "normalized_name": "משעול גושן"}],
        )
        self.assertEqual(res_swap.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_swap.iloc[0]["best_LAMAS_id"], "353")
        self.assertEqual(res_swap.iloc[0]["best_score"], 100.0)

    def test_mevo_exact_match_preferred_when_both_bare_and_mevo_exist(self):
        lamas = [
            {"LAMAS_id": "10", "LAMAS_name": "דולב", "normalized_name": "דולב"},
            {"LAMAS_id": "20", "LAMAS_name": "מבוא דולב", "normalized_name": "מבוא דולב"},
        ]
        res = _run_match(["מבוא דולב", "דולב"], lamas)
        self.assertEqual(res.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res.iloc[0]["best_LAMAS_id"], "20")
        self.assertEqual(res.iloc[1]["status"], "CONFIDENT")
        self.assertEqual(res.iloc[1]["best_LAMAS_id"], "10")

    def test_mevo_vs_derech_tie_stays_needs_ai_for_residential_road(self):
        osm = pd.DataFrame(
            {
                "osm_id": ["1"],
                "osm_name": ["נגבה"],
                "normalized_name": ["נגבה"],
                "highway": ["residential"],
            }
        )
        lamas = pd.DataFrame(
            [
                {"LAMAS_id": "1117", "LAMAS_name": "דרך נגבה", "normalized_name": "דרך נגבה"},
                {"LAMAS_id": "1546", "LAMAS_name": "מבוא נגבה", "normalized_name": "מבוא נגבה"},
            ]
        )
        res = find_fuzzy_candidates(osm, lamas)
        self.assertEqual(res.iloc[0]["status"], "NEEDS_AI")

    def test_mevo_settlement_name_guard(self):
        res = _run_match(
            ["מבוא בית זית"],
            [{"LAMAS_id": "9000", "LAMAS_name": "בית זית", "normalized_name": "בית זית"}],
            city="בית זית",
        )
        self.assertEqual(res.iloc[0]["status"], "NEEDS_AI")

    def test_single_word_ktiv_yy_ww_matches_confidently(self):
        res = _run_match(
            ["מבוא הוורד", "איר", "סיוון"],
            [
                {"LAMAS_id": "208", "LAMAS_name": "הורד", "normalized_name": "הורד"},
                {"LAMAS_id": "459", "LAMAS_name": "אייר", "normalized_name": "אייר"},
                {"LAMAS_id": "797", "LAMAS_name": "סיון", "normalized_name": "סיון"},
            ],
        )
        self.assertEqual(res.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res.iloc[0]["best_LAMAS_id"], "208")
        self.assertEqual(res.iloc[0]["best_score"], 95.0)
        self.assertEqual(res.iloc[1]["status"], "CONFIDENT")
        self.assertEqual(res.iloc[1]["best_LAMAS_id"], "459")
        self.assertEqual(res.iloc[1]["best_score"], 95.0)
        self.assertEqual(res.iloc[2]["status"], "CONFIDENT")
        self.assertEqual(res.iloc[2]["best_LAMAS_id"], "797")
        self.assertEqual(res.iloc[2]["best_score"], 95.0)

    def test_single_word_ktiv_guards_ambiguity_settlement_and_feature(self):
        # Ambiguous across 2 LAMAS IDs stays NEEDS_AI.
        res_amb = _run_match(
            ["הוורד"],
            [
                {"LAMAS_id": "10", "LAMAS_name": "הורד", "normalized_name": "הורד"},
                {"LAMAS_id": "20", "LAMAS_name": "דרך הורד", "normalized_name": "דרך הורד"},
            ],
        )
        self.assertEqual(res_amb.iloc[0]["status"], "NEEDS_AI")

        # Settlement own-name stays NEEDS_AI.
        res_city = _run_match(
            ["אחוות"],
            [{"LAMAS_id": "9000", "LAMAS_name": "אחוות", "normalized_name": "אחוות"}],
            city="אחוות",
        )
        self.assertEqual(res_city.iloc[0]["status"], "CONFIDENT")  # exact match
        res_city_ktiv = _run_match(
            ["אחווה"],
            [{"LAMAS_id": "9000", "LAMAS_name": "אחוה", "normalized_name": "אחוה"}],
            city="אחוה",
        )
        self.assertEqual(res_city_ktiv.iloc[0]["status"], "NEEDS_AI")

        # Non-street feature prefix stays NEEDS_AI.
        osm_feat = pd.DataFrame(
            {
                "osm_id": ["f1"],
                "osm_name": ["כיכר הוורד"],
                "normalized_name": ["כיכר הוורד"],
            }
        )
        lam_feat = pd.DataFrame(
            [{"LAMAS_id": "208", "LAMAS_name": "הורד", "normalized_name": "הורד"}]
        )
        res_feat = find_fuzzy_candidates(osm_feat, lam_feat)
        self.assertEqual(res_feat.iloc[0]["status"], "NEEDS_AI")

    def test_word_reorder_honorific_ktiv_semicolon_and_feature_guard(self):
        # Exact reversed word order, honorific+ktiv differences, and semicolon dual
        # names match confidently, while squares/parks do NOT match plain streets.
        osm = pd.DataFrame(
            {
                "osm_id": ["1", "2", "3", "4", "5", "6", "7"],
                "osm_name": [
                    "דוד רמז",
                    "הרב גד מכלוף",
                    "הרב חיי טייב",
                    "שדרות ויצמן;ויצמן",
                    "כיכר יוסף גרינוולד",
                    "כיכר מארק שאגאל",
                    "פארק גילה",
                ],
                "normalized_name": [
                    normalize_street_name(n)
                    for n in [
                        "דוד רמז",
                        "הרב גד מכלוף",
                        "הרב חיי טייב",
                        "שדרות ויצמן;ויצמן",
                        "כיכר יוסף גרינוולד",
                        "כיכר מארק שאגאל",
                        "פארק גילה",
                    ]
                ],
                "city": ["נתניה"] * 7,
            }
        )
        lamas = pd.DataFrame(
            [
                {"LAMAS_id": "10", "LAMAS_name": "רמז דוד", "normalized_name": normalize_street_name("רמז דוד")},
                {"LAMAS_id": "20", "LAMAS_name": "מכלוף גד", "normalized_name": normalize_street_name("מכלוף גד")},
                {"LAMAS_id": "30", "LAMAS_name": "הרב טייב חי", "normalized_name": normalize_street_name("הרב טייב חי")},
                {"LAMAS_id": "40", "LAMAS_name": "שד ויצמן", "normalized_name": normalize_street_name("שד ויצמן")},
                {"LAMAS_id": "50", "LAMAS_name": "יוסי גרינוולד", "normalized_name": normalize_street_name("יוסי גרינוולד")},
                {"LAMAS_id": "60", "LAMAS_name": "מארק שאגל", "normalized_name": normalize_street_name("מארק שאגל")},
                {"LAMAS_id": "70", "LAMAS_name": "שכון גילה", "normalized_name": normalize_street_name("שכון גילה")},
            ]
        )
        res = find_fuzzy_candidates(osm, lamas)
        self.assertEqual(list(res["status"])[:4], ["CONFIDENT"] * 4)
        self.assertEqual(list(res["best_LAMAS_id"])[:4], ["10", "20", "30", "40"])
        self.assertEqual(list(res["status"])[4:], ["NEEDS_AI", "NEEDS_AI", "NEEDS_AI"])


class TestSettlementNameGuard(unittest.TestCase):
    """Settlement pseudo-records must never be absorbed via core matching."""

    def test_road_named_after_settlement_not_core_matched(self):
        # From the log: small settlements keep a single "אלעזר"-style record;
        # a road "דרך אלעזר" must not confidently match it via core stripping.
        result = _run_match(
            ["דרך אלעזר"],
            [{"LAMAS_id": "10", "LAMAS_name": "אלעזר", "normalized_name": "אלעזר"}],
            city="אלעזר",
        )
        self.assertEqual(result.iloc[0]["status"], "NEEDS_AI")

    def test_exact_settlement_name_match_still_confident(self):
        # Documents the pre-existing boundary: a full-name exact match keeps
        # working exactly as before the core scoring was introduced.
        result = _run_match(
            ["אלעזר"],
            [{"LAMAS_id": "10", "LAMAS_name": "אלעזר", "normalized_name": "אלעזר"}],
            city="אלעזר",
        )
        self.assertEqual(result.iloc[0]["status"], "CONFIDENT")

    def test_guard_is_applied_per_city(self):
        # In a different city there is no settlement-name conflict at all.
        result = _run_match(
            ["דרך אלעזר"],
            [{"LAMAS_id": "10", "LAMAS_name": "אלעזר", "normalized_name": "אלעזר"}],
            city="רחובות",
        )
        self.assertEqual(result.iloc[0]["status"], "CONFIDENT")


class TestInfrastructureStaysUnmatched(unittest.TestCase):
    def test_road_variants_stay_below_threshold(self):
        # From the log: אלקנה "כביש ביטחון" vs "כביש ביטחון אלקנה" — partial
        # infrastructure names must not become confident.
        result = _run_match(
            ["כביש ביטחון"],
            [
                {
                    "LAMAS_id": "10",
                    "LAMAS_name": "כביש ביטחון אלקנה",
                    "normalized_name": "כביש ביטחון אלקנה",
                }
            ],
        )
        self.assertEqual(result.iloc[0]["status"], "NEEDS_AI")
        self.assertLess(result.iloc[0]["best_score"], 90.0)

    def test_hebrew_original_osm_name_rescues_wrong_name_he(self):
        osm = pd.DataFrame(
            {
                "osm_id": ["w284219294", "w999"],
                "osm_name": ["אלכסנדר הייג", "כיכר אלכסנדר"],
                "osm_name_original": ["אלכסנדר איג", "אלכסנדר איג"],
                "normalized_name": [
                    normalize_street_name("אלכסנדר הייג"),
                    normalize_street_name("כיכר אלכסנדר"),
                ],
                "city": ["ירושלים", "ירושלים"],
            }
        )
        lamas = pd.DataFrame(
            [
                {
                    "LAMAS_id": "4597",
                    "LAMAS_name": "אלכסנדר איג",
                    "normalized_name": normalize_street_name("אלכסנדר איג"),
                }
            ]
        )
        res = find_fuzzy_candidates(osm, lamas)
        by_id = res.set_index("osm_id")
        self.assertEqual(by_id.loc["w284219294", "status"], "CONFIDENT")
        self.assertEqual(by_id.loc["w284219294", "best_LAMAS_id"], "4597")
        self.assertEqual(by_id.loc["w284219294", "best_score"], 100.0)
        # Non-street feature prefixes must not silently drop their square/park guard.
        self.assertEqual(by_id.loc["w999", "status"], "NEEDS_AI")


class TestOfficialAliasOrdering(unittest.TestCase):
    def test_build_lamas_aliases_ranks_official_first_then_similar_variants(self):
        df = pd.DataFrame(
            [
                {"LAMAS_id": "1753", "LAMAS_name": "ב זקנים ב ל", "is_official": False},
                {"LAMAS_id": "1753", "LAMAS_name": "בית לחם", "is_official": False},
                {"LAMAS_id": "1753", "LAMAS_name": "דרך ב לחם", "is_official": False},
                {"LAMAS_id": "1753", "LAMAS_name": "דרך בית לחם", "is_official": True},
            ]
        )
        aliases = build_lamas_aliases(df)
        self.assertEqual(aliases["1753"][0], "דרך בית לחם")
        self.assertEqual(aliases["1753"][-1], "ב זקנים ב ל")
        self.assertLess(aliases["1753"].index("בית לחם"), aliases["1753"].index("ב זקנים ב ל"))

    def test_build_lamas_aliases_excludes_cryptic_synonyms_when_requested(self):
        df = pd.DataFrame(
            [
                {"LAMAS_id": "1753", "LAMAS_name": "דרך בית לחם", "is_official": True},
                {"LAMAS_id": "1753", "LAMAS_name": "דרך ב לחם", "is_official": False},
                {"LAMAS_id": "1753", "LAMAS_name": "ב זקנים ב ל", "is_official": False},
                {"LAMAS_id": "1004", "LAMAS_name": "קרית משה", "is_official": True},
                {"LAMAS_id": "1004", "LAMAS_name": "ב דיסקן ג ש", "is_official": False},
                {"LAMAS_id": "1004", "LAMAS_name": "ק משה ב חתו", "is_official": False},
                {"LAMAS_id": "1004", "LAMAS_name": "ש חסכ ש נבי", "is_official": False},
                {"LAMAS_id": "306", "LAMAS_name": "א.ד. גורדון", "is_official": True},
                {"LAMAS_id": "306", "LAMAS_name": "א ד גורדון", "is_official": False},
                {"LAMAS_id": "1126", "LAMAS_name": "נזר דוד", "is_official": True},
                {"LAMAS_id": "1126", "LAMAS_name": "ככר מ צ קרוך", "is_official": False},
                {"LAMAS_id": "801", "LAMAS_name": "הקרן הקיימת", "is_official": True},
                {"LAMAS_id": "801", "LAMAS_name": "ק ק ל", "is_official": False},
            ]
        )
        cleaned = build_lamas_aliases(df, exclude_cryptic_synonyms=True)
        self.assertEqual(cleaned["1753"], ["דרך בית לחם", "דרך ב לחם"])
        self.assertEqual(cleaned["1004"], ["קרית משה"])
        self.assertIn("א ד גורדון", cleaned["306"])
        self.assertIn("ככר מ צ קרוך", cleaned["1126"])
        self.assertIn("ק ק ל", cleaned["801"])

    def test_build_lamas_aliases_handles_street_name_status_and_columnless_fallback(self):
        status_df = pd.DataFrame(
            [
                {"LAMAS_id": "10", "LAMAS_name": "אבג", "street_name_status": "synonym of 10"},
                {"LAMAS_id": "10", "LAMAS_name": "רחוב אבג", "street_name_status": "official"},
            ]
        )
        self.assertEqual(build_lamas_aliases(status_df)["10"], ["רחוב אבג", "אבג"])

        plain_df = pd.DataFrame(
            [
                {"LAMAS_id": "10", "LAMAS_name": "ב"},
                {"LAMAS_id": "10", "LAMAS_name": "א"},
            ]
        )
        self.assertEqual(build_lamas_aliases(plain_df)["10"], ["א", "ב"])

    def test_find_fuzzy_candidates_prefers_official_display_name(self):
        osm = pd.DataFrame(
            {
                "osm_id": ["w1"],
                "osm_name": ["דרך בית לחם"],
                "normalized_name": [normalize_street_name("דרך בית לחם")],
                "city": ["ירושלים"],
            }
        )
        lamas = pd.DataFrame(
            [
                {
                    "LAMAS_id": "1753",
                    "LAMAS_name": "ב זקנים ב ל",
                    "normalized_name": normalize_street_name("ב זקנים ב ל"),
                    "is_official": False,
                },
                {
                    "LAMAS_id": "1753",
                    "LAMAS_name": "דרך בית לחם",
                    "normalized_name": normalize_street_name("דרך בית לחם"),
                    "is_official": True,
                },
            ]
        )
        res = find_fuzzy_candidates(osm, lamas)
        self.assertEqual(res.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res.iloc[0]["best_LAMAS_name"], "דרך בית לחם")


class TestNewIssueMatchingRules(unittest.TestCase):
    """Regression tests for issues #56, #57, #58, and #69."""

    def test_iris_irus_spelling_equivalence_and_ambiguity_guard(self):
        # Issue #56: בית שאן "איריס" -> LAMAS "אירוס" [236].
        res = _run_match(
            ["איריס"],
            [{"LAMAS_id": "236", "LAMAS_name": "אירוס", "normalized_name": "אירוס"}],
            city="בית שאן",
        )
        self.assertEqual(res.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res.iloc[0]["best_LAMAS_id"], "236")
        self.assertEqual(res.iloc[0]["best_score"], 95.0)

        # Negative: city with two distinct IDs for איריס and אירוס must stay NEEDS_AI (or exact match).
        res_two = _run_match(
            ["האיריס"],
            [
                {"LAMAS_id": "10", "LAMAS_name": "משעול האיריס", "normalized_name": "משעול האיריס"},
                {"LAMAS_id": "20", "LAMAS_name": "אירוס", "normalized_name": "אירוס"},
            ],
            city="אופקים",
        )
        # Exact core match on "האיריס" -> "משעול האיריס" wins cleanly, whereas
        # an ambiguous double-ID lookup without an exact core stays NEEDS_AI.
        self.assertEqual(res_two.iloc[0]["best_LAMAS_id"], "10")

        res_amb = _run_match(
            ["איריס גן"],
            [
                {"LAMAS_id": "10", "LAMAS_name": "אירוס גן", "normalized_name": "אירוס גן"},
                {"LAMAS_id": "20", "LAMAS_name": "סמטת איריס גן", "normalized_name": "סמטת איריס גן"},
            ],
            city="בדיקה",
        )
        self.assertEqual(res_amb.iloc[0]["best_LAMAS_id"], "20")

        res_amb_none = _run_match(
            ["איריס פרק"],
            [
                {"LAMAS_id": "10", "LAMAS_name": "אירוס פרק", "normalized_name": "אירוס פרק"},
                {"LAMAS_id": "20", "LAMAS_name": "דרך אירוס פרק", "normalized_name": "דרך אירוס פרק"},
            ],
            city="בדיקה",
        )
        self.assertEqual(res_amb_none.iloc[0]["status"], "NEEDS_AI")

    def test_single_word_leading_he_article_rescue_and_guards(self):
        # Issue #58: בנימינה-גבעת עדה "חרות" -> LAMAS "נחלת ז'בוטינסקי" [107] (synonym "החרות").
        res = _run_match(
            ["חרות"],
            [
                {
                    "LAMAS_id": "107",
                    "LAMAS_name": "נחלת ז'בוטינסקי",
                    "normalized_name": normalize_street_name("נחלת ז'בוטינסקי"),
                    "is_official": True,
                },
                {
                    "LAMAS_id": "107",
                    "LAMAS_name": "החרות",
                    "normalized_name": "החרות",
                    "is_official": False,
                },
            ],
            city="בנימינה-גבעת עדה",
        )
        self.assertEqual(res.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res.iloc[0]["best_LAMAS_id"], "107")
        self.assertEqual(res.iloc[0]["best_LAMAS_name"], "נחלת ז'בוטינסקי")

        # Negative: short 3-letter word ("הדר" vs "דר") must NOT match.
        res_short = _run_match(
            ["הדר"],
            [{"LAMAS_id": "55", "LAMAS_name": "דר", "normalized_name": "דר"}],
            city="בדיקה",
        )
        self.assertEqual(res_short.iloc[0]["status"], "NEEDS_AI")

        # Negative: ambiguous across two LAMAS IDs must stay NEEDS_AI.
        res_amb = _run_match(
            ["חרות"],
            [
                {"LAMAS_id": "10", "LAMAS_name": "החרות", "normalized_name": "החרות"},
                {"LAMAS_id": "20", "LAMAS_name": "דרך החרות", "normalized_name": "דרך החרות"},
            ],
            city="בדיקה",
        )
        self.assertEqual(res_amb.iloc[0]["status"], "NEEDS_AI")

    def test_merged_municipality_constituent_suffix_and_house_number(self):
        # Issue #57: בנימינה-גבעת עדה "כליל החורש 23 גבעת עדה" -> LAMAS "כליל החורש" [3169].
        res = _run_match(
            ["כליל החורש 23 גבעת עדה"],
            [
                {
                    "LAMAS_id": "3169",
                    "LAMAS_name": "כליל החורש",
                    "normalized_name": "כליל החורש",
                    "is_official": True,
                },
                {
                    "LAMAS_id": "3103",
                    "LAMAS_name": "דרך רגבים גבעת עדה",
                    "normalized_name": "דרך רגבים גבעת עדה",
                    "is_official": True,
                },
            ],
            city="בנימינה-גבעת עדה",
        )
        self.assertEqual(res.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res.iloc[0]["best_LAMAS_id"], "3169")

        # Direction (b): unique constituent-suffixed LAMAS street in merged city.
        res_b = _run_match(
            ["הגפן"],
            [
                {
                    "LAMAS_id": "3104",
                    "LAMAS_name": "הגפן צורן",
                    "normalized_name": "הגפן צורן",
                    "is_official": True,
                }
            ],
            city="קדימה-צורן",
        )
        self.assertEqual(res_b.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_b.iloc[0]["best_LAMAS_id"], "3104")

        # Negative (Direction a): "האלון 23 בנימינה" strips to "האלון", which is
        # shared by both LAMAS IDs ("האלון" and "האלון גבעת עדה"), so stays NEEDS_AI.
        res_shared = _run_match(
            ["האלון 23 בנימינה"],
            [
                {"LAMAS_id": "10", "LAMAS_name": "האלון", "normalized_name": "האלון"},
                {
                    "LAMAS_id": "3114",
                    "LAMAS_name": "האלון גבעת עדה",
                    "normalized_name": "האלון גבעת עדה",
                },
            ],
            city="בנימינה-גבעת עדה",
        )
        self.assertEqual(res_shared.iloc[0]["status"], "NEEDS_AI")

        # Negative (Direction b): bare "הגפן" collides across both former towns.
        res_shared_b = _run_match(
            ["הגפן"],
            [
                {"LAMAS_id": "10", "LAMAS_name": "הגפן בנימינה", "normalized_name": "הגפן בנימינה"},
                {
                    "LAMAS_id": "3114",
                    "LAMAS_name": "הגפן גבעת עדה",
                    "normalized_name": "הגפן גבעת עדה",
                },
            ],
            city="בנימינה-גבעת עדה",
        )
        self.assertEqual(res_shared_b.iloc[0]["status"], "NEEDS_AI")

        # Negative: unrelated numbered street ("גדוד 21" vs "גדוד 22") stays NEEDS_AI.
        res_num = _run_match(
            ["גדוד 21"],
            [{"LAMAS_id": "99", "LAMAS_name": "גדוד 22", "normalized_name": "גדוד 22"}],
            city="בנימינה-גבעת עדה",
        )
        self.assertEqual(res_num.iloc[0]["status"], "NEEDS_AI")

    def test_harabanit_honorific_stripped_for_reorder_but_single_word_untouched(self):
        # Issue #69: חיפה "הרבנית חיה מושקא" -> LAMAS "מושקא חיה" [1509].
        res = _run_match(
            ["הרבנית חיה מושקא"],
            [
                {
                    "LAMAS_id": "1509",
                    "LAMAS_name": "מושקא חיה",
                    "normalized_name": "מושקא חיה",
                    "is_official": True,
                }
            ],
            city="חיפה",
        )
        self.assertEqual(res.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res.iloc[0]["best_LAMAS_id"], "1509")

        # Single-word "הרבנית" (e.g. Eilat 834) still matches itself cleanly.
        res_single = _run_match(
            ["הרבנית"],
            [{"LAMAS_id": "834", "LAMAS_name": "הרבנית", "normalized_name": "הרבנית"}],
            city="אילת",
        )
        self.assertEqual(res_single.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_single.iloc[0]["best_LAMAS_id"], "834")

    def test_irit_ayirit_spelling_equiv_respects_ambiguity(self):
        # Issue #80: מגדל "סמטת אירית" -> LAMAS "עירית" [137] when unique.
        res = _run_match(
            ["סמטת אירית"],
            [{"LAMAS_id": "137", "LAMAS_name": "עירית", "normalized_name": "עירית"}],
            city="מגדל",
        )
        self.assertEqual(res.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res.iloc[0]["best_LAMAS_id"], "137")

        # Ambiguity guard: when two distinct IDs both qualify under אירית/עירית, stay NEEDS_AI.
        res_amb = _run_match(
            ["סמטת אירית"],
            [
                {"LAMAS_id": "10", "LAMAS_name": "עירית", "normalized_name": "עירית"},
                {"LAMAS_id": "20", "LAMAS_name": "העירית", "normalized_name": "העירית"},
            ],
            city="אילת",
        )
        self.assertEqual(res_amb.iloc[0]["status"], "NEEDS_AI")

        # When both אירית and עירית exist literally, exact match still picks אירית cleanly.
        res_exact = _run_match(
            ["סמטת אירית"],
            [
                {"LAMAS_id": "10", "LAMAS_name": "משעול אירית", "normalized_name": "משעול אירית"},
                {"LAMAS_id": "20", "LAMAS_name": "סמטת עירית", "normalized_name": "סמטת עירית"},
            ],
            city="אילת",
        )
        self.assertEqual(res_exact.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_exact.iloc[0]["best_LAMAS_id"], "10")

    def test_latin_hebrew_translit_and_arabic_loanword_fallbacks(self):
        # Issue #82: נהריה "Hadvoranit" -> "הדבורנית" [513] (Latin v -> ב).
        res_lat = _run_match(
            ["Hadvoranit"],
            [{"LAMAS_id": "513", "LAMAS_name": "הדבורנית", "normalized_name": "הדבורנית"}],
            city="נהריה",
        )
        self.assertEqual(res_lat.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_lat.iloc[0]["best_LAMAS_id"], "513")

        # Issue #91 helper: כפר קאסם "Tamarindi" -> "תמרינדי" [230].
        res_tam = _run_match(
            ["Tamarindi"],
            [{"LAMAS_id": "230", "LAMAS_name": "תמרינדי", "normalized_name": "תמרינדי"}],
            city="כפר קאסם",
        )
        self.assertEqual(res_tam.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_tam.iloc[0]["best_LAMAS_id"], "230")

        # Issue #85: עפולה "شارع كونتيكت" -> "שד קונטיקט" [196] (5+ char ק<->כ loanword fallback).
        res_ar = _run_match(
            ["شارع كونتيكت"],
            [
                {"LAMAS_id": "196", "LAMAS_name": "שד קונטיקט", "normalized_name": "שדרות קונטיקט"},
                {"LAMAS_id": "196", "LAMAS_name": "קונטיקט", "normalized_name": "קונטיקט"},
            ],
            city="עפולה",
        )
        self.assertEqual(res_ar.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_ar.iloc[0]["best_LAMAS_id"], "196")

    def test_title_place_and_definite_har_rescues(self):
        # Issue #90: קרית גת "שטפנשט" -> "הצדיק משטפנשט" [344].
        res_tz = _run_match(
            ["שטפנשט"],
            [{"LAMAS_id": "344", "LAMAS_name": "הצדיק משטפנשט", "normalized_name": "הצדיק משטפנשט"}],
            city="קרית גת",
        )
        self.assertEqual(res_tz.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_tz.iloc[0]["best_LAMAS_id"], "344")

        # Issue #89: קרית גת "הר השומרון" -> "השומרון" [205].
        res_har = _run_match(
            ["הר השומרון"],
            [{"LAMAS_id": "205", "LAMAS_name": "השומרון", "normalized_name": "השומרון"}],
            city="קרית גת",
        )
        self.assertEqual(res_har.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_har.iloc[0]["best_LAMAS_id"], "205")

        # Negative: "הר תמיר" must not match multi-word person "תמיר שמואל".
        res_neg = _run_match(
            ["הר תמיר"],
            [{"LAMAS_id": "4785", "LAMAS_name": "תמיר שמואל", "normalized_name": "תמיר שמואל"}],
            city="ירושלים",
        )
        self.assertEqual(res_neg.iloc[0]["status"], "NEEDS_AI")

    def test_known_given_name_matches_unique_bare_official_surname(self):
        # Issues #83, #86, #87: "דוד רמז" -> "רמז", "משה הס" -> "הס" without prior alias.
        res_remez = _run_match(
            ["דוד רמז"],
            [{"LAMAS_id": "413", "LAMAS_name": "רמז", "normalized_name": "רמז", "is_official": True}],
            city="נהריה",
        )
        self.assertEqual(res_remez.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_remez.iloc[0]["best_LAMAS_id"], "413")

        res_hess = _run_match(
            ["משה הס"],
            [{"LAMAS_id": "113", "LAMAS_name": "הס", "normalized_name": "הס", "is_official": True}],
            city="קרית אונו",
        )
        self.assertEqual(res_hess.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_hess.iloc[0]["best_LAMAS_id"], "113")

        # Negative: leading-ה definite noun ("אלון היער" -> "היער") must stay NEEDS_AI.
        res_forest = _run_match(
            ["אלון היער"],
            [{"LAMAS_id": "151", "LAMAS_name": "היער", "normalized_name": "היער", "is_official": True}],
            city="טלמון",
        )
        self.assertEqual(res_forest.iloc[0]["status"], "NEEDS_AI")

        # Negative: conflicting first name ("שמעון שהרי" vs "יוסף שהרי") must stay NEEDS_AI.
        res_conf = _run_match(
            ["שמעון שהרי"],
            [{"LAMAS_id": "293", "LAMAS_name": "יוסף שהרי", "normalized_name": "יוסף שהרי", "is_official": True}],
            city="נהריה",
        )
        self.assertEqual(res_conf.iloc[0]["status"], "NEEDS_AI")

    def test_wave7_issue_fixes_96_to_110(self):
        # Issue #100: אשקלון "שבטבט" -> LAMAS typo "שבשבט" [1311].
        res_sh = _run_match(
            ["שבטבט"],
            [{"LAMAS_id": "1311", "LAMAS_name": "שבשבט", "normalized_name": "שבשבט"}],
            city="אשקלון",
        )
        self.assertEqual(res_sh.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_sh.iloc[0]["best_LAMAS_id"], "1311")

        # Issue #106: בני יהודה "נוף גולן" -> "גולן" [201].
        res_nof = _run_match(
            ["נוף גולן"],
            [{"LAMAS_id": "201", "LAMAS_name": "גולן", "normalized_name": "גולן"}],
            city="בני יהודה",
        )
        self.assertEqual(res_nof.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_nof.iloc[0]["best_LAMAS_id"], "201")

        # Issue #107: חולון "דוד רמז" -> "רמז" [918], ignoring neighborhood 6565 "נווה רמז" (syn "ש נוה רמז").
        res_rem = _run_match(
            ["דוד רמז"],
            [
                {"LAMAS_id": "918", "LAMAS_name": "רמז", "normalized_name": "רמז", "is_official": True},
                {"LAMAS_id": "6565", "LAMAS_name": "נווה רמז", "normalized_name": "נווה רמז", "is_official": True},
                {"LAMAS_id": "6565", "LAMAS_name": "ש נוה רמז", "normalized_name": "ש נוה רמז", "is_official": False},
            ],
            city="חולון",
        )
        self.assertEqual(res_rem.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_rem.iloc[0]["best_LAMAS_id"], "918")

        # Issue #108: חולון reversed "מזא\"ה יעקב" -> "מזא\"ה" [508].
        res_maz = _run_match(
            ['מזאה יעקב'],
            [{"LAMAS_id": "508", "LAMAS_name": 'מזא"ה', "normalized_name": "מזאה", "is_official": True}],
            city="חולון",
        )
        self.assertEqual(res_maz.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_maz.iloc[0]["best_LAMAS_id"], "508")

        # Issue #110: תל אביב "עובד" -> "סמ עובד" [2334], breaking core tie vs neighborhood 6774 "שכ עובד".
        res_ov = _run_match(
            ["עובד"],
            [
                {"LAMAS_id": "2334", "LAMAS_name": "סמ עובד", "normalized_name": "סמטת עובד", "is_official": True},
                {"LAMAS_id": "6774", "LAMAS_name": "שכ עובד", "normalized_name": "שכונת עובד", "is_official": True},
            ],
            city="תל אביב - יפו",
        )
        self.assertEqual(res_ov.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_ov.iloc[0]["best_LAMAS_id"], "2334")

        # Issue #104: באר שבע "יוסף קלאוזנר" -> "קלאוזנר" [520] despite unrelated street 936 "יוסף".
        res_kl = _run_match(
            ["יוסף קלאוזנר"],
            [
                {"LAMAS_id": "520", "LAMAS_name": "קלאוזנר", "normalized_name": "קלאוזנר", "is_official": True},
                {"LAMAS_id": "936", "LAMAS_name": "יוסף", "normalized_name": "יוסף", "is_official": True},
            ],
            city="באר שבע",
        )
        self.assertEqual(res_kl.iloc[0]["status"], "CONFIDENT")
        self.assertEqual(res_kl.iloc[0]["best_LAMAS_id"], "520")


if __name__ == "__main__":
    unittest.main()
