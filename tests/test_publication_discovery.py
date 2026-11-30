import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from scripts import update_publications as updater


CELL_PII = "S0092-8674(26)01281-X"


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
        self.assertEqual(set(rows), {"1", "2", "3", "4"})
        self.assertEqual([p["doi"] for p in catalog if not p["pmid"]], ["10.1000/group"])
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
        self.assertEqual(session.get.call_args.kwargs["params"]["query.author"], "Cayo Biobank")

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
