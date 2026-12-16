"""Person-name initials ("ש.ז. לוין") expanded against LAMAS names and synonyms."""

import unittest

import pandas as pd

from normalization import (
    find_fuzzy_candidates,
    initials_expand_to,
    normalize_street_name,
    split_person_initials,
)


def _lamas(rows):
    df = pd.DataFrame(rows, columns=["LAMAS_id", "LAMAS_name", "street_name_status"])
    df["normalized_name"] = df["LAMAS_name"].map(normalize_street_name)
    return df


def _match(osm_names, lamas_df, city="הרצליה"):
    osm = pd.DataFrame(
        {
            "osm_id": [f"w{i}" for i in range(len(osm_names))],
            "osm_name": osm_names,
            "city": [city] * len(osm_names),
        }
    )
    osm["normalized_name"] = osm["osm_name"].map(normalize_street_name)
    return find_fuzzy_candidates(osm, lamas_df).set_index("osm_id")


# Herzliya (6400) street 405 exactly as published by LAMAS / data.gov.il.
HERZLIYA_LEVIN = [
    ("405", "לוין שמעון זאב", "official"),
    ("405", "לוין שמעון", "synonym of 405"),
    ("405", "לוין", "synonym of 405"),
]


class TestSplitPersonInitials(unittest.TestCase):
    def test_dotted_geresh_and_gershayim_initials(self):
        self.assertEqual(split_person_initials("ש.ז. לוין"), (("ש", "ז"), ("לוין",)))
        self.assertEqual(split_person_initials("א.ד.גורדון"), (("א", "ד"), ("גורדון",)))
        self.assertEqual(split_person_initials("רחוב ש. לוין"), (("ש",), ("לוין",)))
        self.assertEqual(split_person_initials('י"ל פרץ'), (("י", "ל"), ("פרץ",)))
        self.assertEqual(split_person_initials("ש״י עגנון"), (("ש", "י"), ("עגנון",)))

    def test_abbreviations_and_rabbi_are_not_initials(self):
        self.assertIsNone(split_person_initials("רח' הרצל"))
        self.assertIsNone(split_person_initials("שד' רוטשילד"))
        self.assertIsNone(split_person_initials("ר' עקיבא"))
        self.assertIsNone(split_person_initials('צה"ל'))
        self.assertIsNone(split_person_initials("שז לוין"))  # no explicit punctuation
        self.assertIsNone(split_person_initials(None))

    def test_real_world_false_positives_are_rejected(self):
        # Transliteration geresh, titles, ordinal suffixes and date names seen in
        # the published settlement pages must not be read as given-name initials.
        for label in [
            "זאב ז'בוטינסקי",
            "ג'ורג' וושינגטון",
            "שדרות ג'יימס דה רוטשילד",
            "וינסטון צ'רצ'יל",
            'ד"ר וייסברג',
            'ניסתר ד"ר',
            "ברוש א' , רותם א'",
            "כיכר מייסדי כפר גנים א'",
            'גשר הרלינג ע"ש הרב לנדא',
            'ז"ר (ז. ריבלין)',
            'כיכר ש"י',
        ]:
            with self.subTest(label=label):
                self.assertIsNone(split_person_initials(label))

    def test_initials_after_title_or_feature_word(self):
        self.assertEqual(
            split_person_initials("פרופ׳ א.ד. ברגמן"), (("א", "ד"), ("ברגמן",))
        )
        self.assertEqual(split_person_initials("הרב א. גורדון"), (("א",), ("גורדון",)))
        self.assertEqual(
            split_person_initials("כיכר ש.ז. לוין"), (("ש", "ז"), ("כיכר", "לוין"))
        )

    def test_expansion_requires_one_to_one_ordered_initials(self):
        self.assertTrue(initials_expand_to(("ש", "ז"), ("לוין",), ("לוין", "שמעון", "זאב")))
        self.assertTrue(initials_expand_to(("ש", "ז"), ("לוין",), ("שמעון", "זאב", "לוין")))
        self.assertFalse(initials_expand_to(("ז", "ש"), ("לוין",), ("לוין", "שמעון", "זאב")))
        self.assertFalse(initials_expand_to(("ש",), ("לוין",), ("לוין", "שמעון", "זאב")))
        self.assertFalse(initials_expand_to(("ש", "ז"), ("לוין",), ("לוין",)))
        self.assertFalse(initials_expand_to(("ש", "ז"), ("כהן",), ("לוין", "שמעון", "זאב")))


class TestInitialsMatching(unittest.TestCase):
    def test_herzliya_levin_is_confident(self):
        res = _match(["ש.ז. לוין"], _lamas(HERZLIYA_LEVIN))
        self.assertEqual(res.loc["w0", "status"], "CONFIDENT")
        self.assertEqual(res.loc["w0", "best_LAMAS_id"], "405")
        self.assertEqual(res.loc["w0", "best_LAMAS_name"], "לוין שמעון זאב")
        self.assertGreaterEqual(res.loc["w0", "best_score"], 90.0)

    def test_single_initial_matches_through_synonym(self):
        # "ש. לוין" only expands to the synonym "לוין שמעון" of street 405.
        lamas = _lamas(HERZLIYA_LEVIN + [("500", "סוקולוב", "official")])
        res = _match(["ש. לוין", "רחוב ש.ז. לוין"], lamas)
        self.assertEqual(res.loc["w0", "status"], "CONFIDENT")
        self.assertEqual(res.loc["w0", "best_LAMAS_id"], "405")
        self.assertEqual(res.loc["w1", "status"], "CONFIDENT")
        self.assertEqual(res.loc["w1", "best_LAMAS_id"], "405")

    def test_initials_disambiguate_namesakes(self):
        lamas = _lamas(
            [
                ("405", "לוין שמעון זאב", "official"),
                ("700", "לוין יהודה", "official"),
            ]
        )
        res = _match(["ש.ז. לוין", "י. לוין"], lamas)
        self.assertEqual(res.loc["w0", "best_LAMAS_id"], "405")
        self.assertEqual(res.loc["w0", "status"], "CONFIDENT")
        self.assertEqual(res.loc["w1", "best_LAMAS_id"], "700")
        self.assertEqual(res.loc["w1", "status"], "CONFIDENT")

    def test_ambiguous_or_mismatched_initials_stay_with_ai(self):
        lamas = _lamas(
            [
                ("405", "לוין שמעון", "official"),
                ("406", "לוין שלמה", "official"),
                ("500", "גורדון אהרן דוד", "official"),
            ]
        )
        res = _match(["ש. לוין", "מ.ז. לוין", "י.ל. גורדון"], lamas)
        self.assertEqual(res.loc["w0", "status"], "NEEDS_AI")  # two "ש. לוין"
        self.assertEqual(res.loc["w1", "status"], "NEEDS_AI")  # wrong initials
        self.assertEqual(res.loc["w2", "status"], "NEEDS_AI")  # א.ד. ≠ י.ל.

    def test_classic_initials_streets(self):
        lamas = _lamas(
            [
                ("10", "גורדון אהרן דוד", "official"),
                ("20", "פרץ יצחק לייב", "official"),
                ("30", "עגנון שמואל יוסף", "official"),
            ]
        )
        res = _match(["א.ד. גורדון", 'י"ל פרץ', "ש.י. עגנון"], lamas)
        self.assertEqual(list(res["best_LAMAS_id"]), ["10", "20", "30"])
        self.assertTrue((res["status"] == "CONFIDENT").all())

    def test_bare_official_surname_fallback_and_hebrew_date_guards(self):
        # Issue #43: Ra'anana stores only the bare surname "פרץ" (302) alongside
        # the neighborhood "שכ פרץ" (6527).
        raanana_lamas = _lamas(
            [
                ("302", "פרץ", "official"),
                ("6527", "שכ פרץ", "official"),
            ]
        )
        res = _match(["י.ל. פרץ"], raanana_lamas, city="רעננה")
        self.assertEqual(res.loc["w0", "status"], "CONFIDENT")
        self.assertEqual(res.loc["w0", "best_LAMAS_id"], "302")
        self.assertEqual(res.loc["w0", "best_LAMAS_name"], "פרץ")

        # Unique bare official surname ("הרטום") and acronym+surname alias pair ("ח\"ן" + "ביאליק").
        jer_res = _match(["א.ש. הרטום"], _lamas([("5503", "הרטום", "official")]), city="ירושלים")
        self.assertEqual(jer_res.loc["w0", "status"], "CONFIDENT")
        self.assertEqual(jer_res.loc["w0", "best_LAMAS_id"], "5503")

        giv_lamas = _lamas(
            [
                ("519", 'ח"ן', "official"),
                ("519", "חן", "synonym of 519"),
                ("519", "ביאליק", "synonym of 519"),
            ]
        )
        giv_res = _match(['ח"ן ביאליק'], giv_lamas, city="גבעתיים")
        self.assertEqual(giv_res.loc["w0", "status"], "CONFIDENT")
        self.assertEqual(giv_res.loc["w0", "best_LAMAS_id"], "519")

        # Negative guards:
        # 1. Wrong initials must NOT fall back to a bare-surname synonym when the street carries given names.
        wrong_init = _match(["מ.ז. לוין"], _lamas(HERZLIYA_LEVIN))
        self.assertEqual(wrong_init.loc["w0", "status"], "NEEDS_AI")

        # 2. Ambiguous bare surnames across multiple LAMAS IDs stay NEEDS_AI.
        ambig = _lamas([("122", "הבנים", "official"), ("656", "משעול הבנים", "official")])
        self.assertEqual(_match(["י.ל. הבנים"], ambig).loc["w0", "status"], "NEEDS_AI")

        # 3. Hebrew calendar date names are not person initials.
        self.assertIsNone(split_person_initials("כיכר ה' באייר"))
        self.assertIsNone(split_person_initials('דרך י"ד באלול'))


class TestSpelledPersonToBareSurname(unittest.TestCase):
    """Issue #54: full OSM person name vs a bare official LAMAS surname."""

    MAZKERET_BATYA = [
        ("180", "הרשקוביץ", "official"),
        ("180", "הרשקוביץ אליהו משה", "synonym of 180"),
        ("180", "אליהו משה הרשקוביץ", "synonym of 180"),
        ("180", "משה אליהו הרשקוביץ", "synonym of 180"),
        ("181", "פנחס ספיר", "official"),
    ]

    def test_spelled_out_given_name_matches_unique_bare_official_surname(self):
        res = _match(["חיים הרשקוביץ"], _lamas(self.MAZKERET_BATYA), city="מזכרת בתיה")
        self.assertEqual(res.loc["w0", "status"], "CONFIDENT")
        self.assertEqual(res.loc["w0", "best_LAMAS_id"], "180")
        self.assertEqual(res.loc["w0", "best_LAMAS_name"], "הרשקוביץ")
        self.assertGreaterEqual(res.loc["w0", "best_score"], 95.0)

    def test_no_person_alias_means_no_bare_surname_rescue(self):
        # A one-word street without a person-name alias is not evidence that
        # the last OSM word is a surname of the same street.
        lamas = _lamas([("180", "הרשקוביץ", "official"), ("500", "ספיר", "official")])
        res = _match(["חיים הרשקוביץ"], lamas, city="מזכרת בתיה")
        self.assertEqual(res.loc["w0", "status"], "NEEDS_AI")

    def test_ambiguous_bare_surname_stays_with_ai(self):
        lamas = _lamas(
            [
                ("180", "הרשקוביץ", "official"),
                ("180", "אליהו הרשקוביץ", "synonym of 180"),
                ("500", "הרשקוביץ", "official"),
                ("500", "יעקב הרשקוביץ", "synonym of 500"),
            ]
        )
        res = _match(["חיים הרשקוביץ"], lamas, city="מזכרת בתיה")
        self.assertEqual(res.loc["w0", "status"], "NEEDS_AI")

    def test_generic_or_poi_words_are_not_person_names(self):
        lamas = _lamas(
            [
                ("10", "דוד", "official"),
                ("10", "דוד המלך", "synonym of 10"),
                ("20", "ג'ורג'", "official"),
                ("20", "מלך ג'ורג'", "synonym of 20"),
                ("30", "יצחק", "official"),
                ("30", "יצחק בן נחלת", "synonym of 30"),
            ]
        )
        res = _match(
            ["בית דוד", "עיר ג'ורג'", "נחלת יצחק"], lamas, city="ירושלים"
        )
        self.assertTrue((res["status"] == "NEEDS_AI").all())

    def test_rishon_lezion_ozeri_matches_bare_surname_with_honorific(self):
        lamas = _lamas(
            [
                ("109", "הרב עוזרי", "official"),
                ("109", "עוזרי", "synonym of 109"),
                ("109", "הרב עובדיה עוזרי", "synonym of 109"),
                ("109", "עובדיה עוזרי", "synonym of 109"),
            ]
        )
        res = _match(["סעדיה עוזרי"], lamas, city="ראשון לציון")
        self.assertEqual(res.loc["w0", "status"], "CONFIDENT")
        self.assertEqual(res.loc["w0", "best_LAMAS_id"], "109")
        self.assertEqual(res.loc["w0", "best_LAMAS_name"], "הרב עוזרי")
        self.assertGreaterEqual(res.loc["w0", "best_score"], 95.0)

    def test_patronymics_and_given_name_surnames_do_not_match(self):
        lamas = _lamas(
            [
                ("197", "יהודה", "official"),
                ("197", "יהודה המכבי", "synonym of 197"),
                ("245", "בן יהודה", "official"),
                ("703", "שד אליעזר", "official"),
                ("703", "אליעזר שדרות", "synonym of 703"),
                ("444", "בן אליעזר", "official"),
                ("377", "יוסף", "official"),
                ("377", "שבט יוסף", "synonym of 377"),
                ("526", "רחל", "official"),
                ("526", "רחל סמטה", "synonym of 526"),
                ("689", "שד יצחק", "official"),
                ("689", "יצחק שד", "synonym of 689"),
                ("6565", "רחביה", "official"),
                ("6565", "ש רחביה", "synonym of 6565"),
            ]
        )
        res = _match(
            [
                "אליעזר בן יהודה",
                "אריה בן אליעזר",
                'המר"ן הרב עובדיה יוסף',
                "הרשנזון רחל",
                "איצקוביטש (יצחק)",
                "שביל כניסה לגן רחביה",
            ],
            lamas,
            city="תל אביב - יפו",
        )
        self.assertTrue((res["status"] == "NEEDS_AI").all())

    def test_rival_given_name_and_citywide_surname_collisions_abort(self):
        lamas_rival = _lamas(
            [
                ("671", "אנדה", "official"),
                ("827", "עמיר", "official"),
                ("827", "רבקה וישראל עמיר", "synonym of 827"),
            ]
        )
        self.assertEqual(
            _match(["אנדה עמיר"], lamas_rival, city="הרצליה").loc["w0", "status"],
            "NEEDS_AI",
        )

        # Surname shared with another LAMAS id (even without bare official name)
        # must prevent 0d from guessing.
        lamas_anatbi = _lamas(
            [
                ("2316", "ענתבי", "official"),
                ("2317", "סמ ענתבי", "official"),
                ("2317", "ענתבי סמטה", "synonym of 2317"),
            ]
        )
        self.assertEqual(
            _match(["אברהם ענתבי"], lamas_anatbi, city="תל אביב - יפו").loc[
                "w0", "status"
            ],
            "NEEDS_AI",
        )

        lamas_reichman = _lamas(
            [
                ("152", "רייכמן", "official"),
                ("152", "רייכמן י מ", "synonym of 152"),
                ("2503", "רייכמן", "official"),
            ]
        )
        self.assertEqual(
            _match(["יהושע רייכמן"], lamas_reichman, city="ירושלים").loc[
                "w0", "status"
            ],
            "NEEDS_AI",
        )

    def test_poi_prefixes_and_compound_punctuation_abort(self):
        lamas = _lamas(
            [
                ("1103", "רוטשילד", "official"),
                ("1103", "אדמונד רוטשילד", "synonym of 1103"),
                ("1018", "בנימין", "official"),
                ("1018", "בנימין הרב", "synonym of 1018"),
            ]
        )
        res = _match(
            ["כניסה לחניון רוטשילד", "תורת חיים/השופט בנימין"],
            lamas,
            city="תל אביב - יפו",
        )
        self.assertTrue((res["status"] == "NEEDS_AI").all())


if __name__ == "__main__":
    unittest.main()
