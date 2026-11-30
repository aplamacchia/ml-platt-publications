import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from scripts import update_publications as updater


CELL_PII = "S0092-8674(26)01281-X"


def scholar_page(key, title, byline, more=False):
    return f"""
        <table><tbody id="gsc_a_b"><tr class="gsc_a_tr"><td class="gsc_a_t">
          <a class="gsc_a_at" href="/citations?citation_for_view=U9Hu2rcAAAAJ:{key}">{title}</a>
          <div class="gs_gray">{byline}</div><div class="gs_gray">Example Journal 3, 1–10</div>
        </td><td class="gsc_a_y">2025</td></tr></tbody></table>
        <button id="gsc_bpf_more" {'' if more else 'disabled'}>Show more</button>"""


def article(pmid, byline, collaborators="", identifiers="", reference=""):
    return f"""
        <PubmedArticle>
          <MedlineCitation><PMID>{pmid}</PMID><Article>
            <ArticleTitle>Fixture {pmid}</ArticleTitle>
            <Journal><Title>Journal {pmid}</Title></Journal>
            <AuthorList>{byline}</AuthorList>
            <Abstract><AbstractText>Data from the Cayo Biobank.</AbstractText></Abstract>
          </Article><InvestigatorList>{collaborators}</InvestigatorList></MedlineCitation>
          <PubmedData><ArticleIdList>{identifiers}</ArticleIdList>{reference}</PubmedData>
        </PubmedArticle>"""


def person(given, affiliation=""):
    return (f"<Author><LastName>Platt</LastName><ForeName>{given}</ForeName>"
            f"<AffiliationInfo><Affiliation>{affiliation}</Affiliation></AffiliationInfo></Author>")


class PublicationDiscoveryTests(unittest.TestCase):
    def test_crossref_rate_limit_preserves_cayo_and_reaches_scholar(self):
        session = Mock()
        limited = updater.requests.Response()
        limited.status_code = 429
        limited.headers["Retry-After"] = "3"
        session.get.side_effect = [limited, limited, limited,
                                   Mock(text=scholar_page("paper", "Profile discovery", "ML Platt"))]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            output, report = root / "publications.json", root / "report.json"
            output.write_text(json.dumps([
                {"title": "Previous Cayo paper", "doi": "10.1000/cayo", "authors": ["Cayo Biobank Research Unit"]},
                {"title": "Blocked Cayo paper", "doi": "10.1000/blocked", "sources": ["crossref_group"]},
            ]))
            (root / "doi_blocklist.txt").write_text("10.1000/blocked\n")
            with patch.multiple(updater, CONFIG_DIR=root, OUTPUT_FILE=output, REPORT_FILE=report,
                                ENABLE_CROSSREF_NAME_FALLBACK=False, ENABLE_CROSSREF_DOI_ENRICHMENT=False), \
                 patch.object(updater, "make_session", return_value=session), \
                 patch.object(updater, "fetch_myncbi", return_value=[]), \
                 patch.object(updater, "fetch_orcid", return_value=[]), \
                 patch.object(updater, "search_pubmed", return_value=set()), \
                 patch.object(updater.time, "sleep") as sleep:
                self.assertEqual(updater.main(), 0)
            self.assertEqual(session.get.call_count, 4)
            sleep.assert_any_call(3)
            data = json.loads(report.read_text())
            self.assertEqual(data["crossref_cayo_biobank"]["status"], "cached")
            self.assertEqual(data["google_scholar_profile"]["status"], "live")
            self.assertEqual({p["title"] for p in json.loads(output.read_text())},
                             {"Previous Cayo paper", "Profile discovery"})

    def test_scheduled_path_discovers_and_filters_credits(self):
        group = "<Author><CollectiveName>The Cayo Biobank Research Unit</CollectiveName></Author>"
        consortium = "<Author><CollectiveName>Example Consortium</CollectiveName></Author>"
        collaborator = "<Investigator><LastName>Platt</LastName><ForeName>Michael L</ForeName></Investigator>"
        pii = f'<ArticleId IdType="pii">{CELL_PII}</ArticleId>'
        reference = f"<ReferenceList><Reference><ArticleIdList>{pii}</ArticleIdList></Reference></ReferenceList>"
        other_author = ("<Author><LastName>Other</LastName><ForeName>Alex</ForeName><AffiliationInfo>"
                        "<Affiliation>University of Pennsylvania</Affiliation></AffiliationInfo></Author>")
        xml = "<PubmedArticleSet>" + "".join([
            article("1", group),
            article("2", consortium, collaborators=collaborator),
            article("3", consortium, identifiers=pii),
            article("4", person("M.", "University of Pennsylvania")),
            article("5", person("M.") + other_author),
            article("6", person("Jonathan M", "Duke University"), reference=reference),
            article("7", group),
        ]) + "</PubmedArticleSet>"
        session = Mock()
        first_page = {"esearchresult": {"count": "7", "idlist": ["1", "2", "3", "4"]}}
        last_page = {"esearchresult": {"count": "7", "idlist": ["5", "6", "7"]}}
        crossref_items = [
            {"DOI": "10.1000/group", "title": ["Crossref-only fixture"], "author": [{"name": "Cayo Biobank"}]},
            {"DOI": "10.1000/mention", "title": ["Cayo Biobank"], "author": [{"family": "Other"}]},
        ]
        session.get.side_effect = [
            Mock(text=""), Mock(status_code=200, **{"json.return_value": {"group": []}}),
            Mock(**{"json.return_value": first_page}), Mock(**{"json.return_value": last_page}), Mock(text=xml),
            Mock(**{"json.return_value": {"message": {"items": crossref_items}}}),
            Mock(text=scholar_page("paper", "Profile discovery", "ML Platt, J Doe")),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "manual_publications.json").write_text(json.dumps([{
                "pii": CELL_PII, "url": "https://example.org/cell-paper",
                "type": "journal-article", "collaborator": "Michael L. Platt",
            }]))
            (root / "pmid_blocklist.txt").write_text("7")
            output, report = root / "publications.json", root / "report.json"
            with patch.multiple(updater, CONFIG_DIR=root, OUTPUT_FILE=output, REPORT_FILE=report,
                                ENABLE_CROSSREF_NAME_FALLBACK=False, ENABLE_CROSSREF_DOI_ENRICHMENT=False), \
                 patch.object(updater, "make_session", return_value=session), patch.object(updater.time, "sleep"):
                self.assertEqual(updater.main(), 0)
            catalog = json.loads(output.read_text())
            rows = {p["pmid"]: p for p in catalog if p["pmid"]}
            self.assertEqual(json.loads(report.read_text())["counts"]["published"], len(catalog))
            self.assertEqual(json.loads(report.read_text())["google_scholar_profile"], {"status": "live", "records": 1})
        self.assertEqual(set(rows), {"1", "2", "3", "4"})
        self.assertEqual({p["title"] for p in catalog if not p["pmid"]}, {"Crossref-only fixture", "Profile discovery"})
        self.assertEqual(rows["1"]["authors"], ["The Cayo Biobank Research Unit"])
        self.assertEqual(rows["2"]["authors"], ["Example Consortium"])
        self.assertIn("pubmed_collaborator", rows["2"]["sources"])
        self.assertEqual(rows["2"]["collaborator"], "Michael L. Platt")
        self.assertEqual(rows["3"]["authors"], ["Example Consortium"])
        self.assertIn("manual", rows["3"]["sources"])
        self.assertEqual(rows["3"]["title"], "Fixture 3")
        self.assertEqual(rows["3"]["url"], "https://example.org/cell-paper")
        self.assertEqual(rows["3"]["collaborator"], "Michael L. Platt")
        self.assertEqual(rows["4"]["authors"], ["M. Platt"])
        search = session.get.call_args_list[2].kwargs["params"]["term"]
        for term in ('"Cayo Biobank Research Unit"[cn]', '"Platt M"[au]', '"Platt ML"[ir]', f'"{CELL_PII}"[aid]'):
            self.assertIn(term, search)
        self.assertEqual(session.get.call_args_list[3].kwargs["params"]["retstart"], "4")
        self.assertEqual(session.get.call_args_list[-2].kwargs["params"]["query.author"], "Cayo Biobank")

    def test_scholar_pagination_merge_and_interrupted_refresh(self):
        session = Mock()
        first = scholar_page("one", "Social choice", "ML Platt, ...", more=True)
        last = scholar_page("two", "Unrelated article", "Jonathan M. Platt")
        with tempfile.TemporaryDirectory() as tmp, patch.object(updater.time, "sleep"), \
             patch.object(updater, "OUTPUT_FILE", Path(tmp) / "publications.json"):
            session.get.side_effect = [Mock(text=first), Mock(text=last)]
            rows, status = updater.google_scholar_profile(session)
            self.assertEqual(status, "live")
            self.assertEqual(session.get.call_args.kwargs["params"]["cstart"], 1)
            self.assertTrue(rows[0].target_credit)
            self.assertEqual(rows[0].authors, [])
            existing = updater.Pub(title="Social choice", year=2025, journal="Journal", doi="10.1000/social",
                                   authors=["Michael L. Platt", "Alex Lee"], sources={"pubmed"})
            retained, = updater.filter_pubs(updater.merge_all([existing, *rows]))
            self.assertEqual(retained.sources, {"pubmed", "google_scholar"})
            self.assertEqual(retained.authors, ["Michael L. Platt", "Alex Lee"])
            self.assertEqual(retained.journal, "Journal")
            self.assertEqual(retained.as_json()["url"], "https://doi.org/10.1000/social")
            session.get.side_effect = [Mock(text=first), Mock(text="<form>CAPTCHA</form>")]
            cached, status = updater.google_scholar_profile(session)
            self.assertEqual(status, "cached")
            self.assertEqual([r.title for r in cached], ["Social choice", "Unrelated article"])
            with patch.object(updater, "GOOGLE_SCHOLAR_PROFILE_URL", "https://scholar.google.com/citations?user=other"):
                session.get.side_effect = [Mock(text=last)]
                self.assertEqual(updater.google_scholar_profile(session), ([], "unavailable"))

    def test_credit_survives_a_better_display_byline(self):
        markup = "<p>select</p><p>A. Lee, M. Platt. A social behaviour study. Nature. 2025. doi: 10.1000/example.</p>"
        cited, = updater.parse_myncbi(markup)
        self.assertEqual(cited.title, "A social behaviour study")
        self.assertIn("M. Platt", cited.authors)
        other = updater.Pub(doi=cited.doi, authors=["Anne L. Lee", "Robert D. Walsh", "Edna M. Lane"])
        merged, = updater.filter_pubs(updater.merge_all([cited, other]))
        self.assertEqual(merged.authors, other.authors)

    def test_crossref_requires_the_curated_publisher_id(self):
        key = updater.pii_key(CELL_PII)
        group = {"name": "Cayo Biobank Research Unit"}
        item = {"title": ["Example"], "DOI": "10.1000/example", "author": [group], "alternative-id": [key]}
        session = Mock()
        session.get.return_value.json.return_value = {"message": {"items": [item]}}
        pub, = updater.fetch_curated_piis(session, {key})
        self.assertEqual(pub.authors, [group["name"]])
        self.assertIn("crossref_pii", pub.sources)
        self.assertTrue(updater.parse_crossref(item, "crossref_name").target_credit)
        self.assertEqual(session.get.call_args.kwargs["params"]["filter"], f"alternative-id:{key}")
        item["alternative-id"] = [key + "1"]
        self.assertEqual(updater.fetch_curated_piis(session, {key}), [])
