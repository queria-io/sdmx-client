import http.server
import tempfile
import threading
import unittest
from pathlib import Path

import duckdb

import sdmx_client as sdmx

STRUCTURE = """<?xml version="1.0"?>
<m:Structure xmlns:m="http://www.sdmx.org/resources/sdmxml/schemas/v2_1/message"
  xmlns:s="http://www.sdmx.org/resources/sdmxml/schemas/v2_1/structure"
  xmlns:c="http://www.sdmx.org/resources/sdmxml/schemas/v2_1/common"><m:Structures>
<s:Dataflows><s:Dataflow id="PRICES" agencyID="X" version="1.0">
  <c:Name xml:lang="fr">Prix</c:Name><c:Name xml:lang="en">Prices</c:Name>
  <s:Structure><Ref id="DSD" agencyID="X" version="1.0"/></s:Structure></s:Dataflow>
<s:Dataflow id="OLD" agencyID="X" version="1.0" isExternalReference="true" structureURL="http://archive/dataflow/X/OLD/1.0">
  <c:Name xml:lang="en">Moved</c:Name></s:Dataflow></s:Dataflows>
<s:Codelists><s:Codelist id="CL_AREA" agencyID="X" version="1.0">
  <s:Code id="JPN"><c:Name xml:lang="en">Japan</c:Name></s:Code>
  <s:Code id="FRA"><c:Name xml:lang="en">France</c:Name></s:Code></s:Codelist></s:Codelists>
<s:Concepts><s:ConceptScheme id="CS" agencyID="X" version="1.0">
  <s:Concept id="AREA"><c:Name xml:lang="en">Reference area</c:Name></s:Concept></s:ConceptScheme></s:Concepts>
<s:DataStructures><s:DataStructure id="DSD" agencyID="X" version="1.0"><s:DataStructureComponents>
  <s:DimensionList>
    <s:Dimension id="AREA" position="2"><s:ConceptIdentity><Ref id="AREA" maintainableParentID="CS"/></s:ConceptIdentity>
      <s:LocalRepresentation><s:Enumeration><Ref id="CL_AREA" agencyID="X" version="1.0"/></s:Enumeration></s:LocalRepresentation></s:Dimension>
    <s:Dimension id="FREQ" position="1"/>
    <s:TimeDimension id="TIME_PERIOD" position="3"/></s:DimensionList>
  <s:AttributeList>
    <s:Attribute id="UNIT"><s:AttributeRelationship><s:Dimension><Ref id="AREA"/></s:Dimension></s:AttributeRelationship></s:Attribute>
    <s:Attribute id="STATUS"><s:AttributeRelationship><s:PrimaryMeasure><Ref id="OBS_VALUE"/></s:PrimaryMeasure></s:AttributeRelationship></s:Attribute>
    <s:Attribute id="NOTE"><s:AttributeRelationship><s:Dimension><Ref id="AREA"/></s:Dimension><s:Dimension><Ref id="TIME_PERIOD"/></s:Dimension></s:AttributeRelationship></s:Attribute>
  </s:AttributeList></s:DataStructureComponents></s:DataStructure></s:DataStructures>
</m:Structures></m:Structure>"""

HEADER = "DATAFLOW,FREQ,AREA,TIME_PERIOD,OBS_VALUE,UNIT,STATUS,NOTE\n"
CSV = HEADER + 'X:PRICES(1.0),A,JPN,2024,1.5,IX,A,\nX:PRICES(1.0),A,JPN,2025,2.5,IX,P,"a, b"\nX:PRICES(1.0),A,JPN,2026,,IX,M,\n'


class _Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.server.seen.append((self.path, self.headers["Accept"]))
        body = (self.server.csv if "/data/" in self.path else STRUCTURE).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class SdmxTest(unittest.TestCase):
    def setUp(self):
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.server.seen, self.server.csv = [], CSV
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.out = Path(directory.name) / "prices"
        self.source = sdmx.Source(f"http://127.0.0.1:{self.server.server_port}/rest", interval=0)

    def convert(self):
        (flow,) = sdmx.dataflows(self.source)
        structure = sdmx.structure(self.source, flow)
        sdmx.download(self.source, flow, self.out / "data.csv")
        return sdmx.convert(self.out / "data.csv", structure, self.out, flow)

    def rows(self, name):
        return duckdb.connect().execute(f"select * from '{self.out / name}.parquet'").fetchall()

    def test_moved_dataflow_is_not_listed(self):
        self.assertEqual([f.id for f in sdmx.dataflows(self.source)], ["PRICES"])

    def test_structure(self):
        (flow,) = sdmx.dataflows(self.source)
        self.assertEqual((flow.key, flow.name), ("X:PRICES", "Prices"))
        structure = sdmx.structure(self.source, flow)
        self.assertEqual(structure.dimensions, [("FREQ", ""), ("AREA", "Reference area")])
        self.assertEqual(structure.series_attributes, ["UNIT"])
        self.assertEqual(structure.observation_attributes, ["STATUS", "NOTE"])

    def test_convert(self):
        self.assertEqual(self.convert(), 2)
        self.assertEqual(
            self.rows("observations"),
            [
                ("X:PRICES", "A.JPN", "2024", 1.5, {"STATUS": "A"}),
                ("X:PRICES", "A.JPN", "2025", 2.5, {"STATUS": "P", "NOTE": "a, b"}),
            ],
        )
        self.assertEqual(self.rows("series"), [("X:PRICES", "A.JPN", {"FREQ": "A", "AREA": "JPN"}, {"UNIT": "IX"})])
        self.assertEqual(self.rows("codes"), [("X:PRICES", "AREA", "JPN", "Japan"), ("X:PRICES", "FREQ", "A", None)])

    def test_not_numeric_value_stops(self):
        self.server.csv = HEADER + "X:PRICES(1.0),A,JPN,2024,high,IX,A,\n"
        with self.assertRaisesRegex(ValueError, "not numeric"):
            self.convert()

    def test_missing_dimension_stops(self):
        self.server.csv = "DATAFLOW,FREQ,TIME_PERIOD,OBS_VALUE\nX,A,2024,1\n"
        with self.assertRaisesRegex(ValueError, "AREA"):
            self.convert()

    def test_data_accept(self):
        self.source.data_accept = "text/csv"
        self.convert()
        self.assertEqual(self.server.seen[-1], ("/rest/data/X,PRICES,1.0/all", "text/csv"))
