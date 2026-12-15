//! `load_rdf` and `retract_rdf`: naming, formats and chunking.
use super::exported;
use crate::{RdfFormat, RdfGraph, Triple};
use oxigraph::io::RdfParser;
use raphtory::{db::graph::assertions::assert_graph_equal, prelude::*};
use std::collections::BTreeSet;

const NT: RdfFormat = RdfFormat::NTriples;

/// The N-Triples fast naming path names terms as `add_triple` does.
#[test]
fn n_triples_names_match_the_full_mapping() {
    let doc = r#"<http://ex/a> <http://ex/p> <http://ex/b> .
<raphtory:a> <http://ex/p> <raphtory:Alice%20Smith> .
<http://ex/a> <raphtory:_default> <raphtory:caf%C3%A9> .
<raphtory:> <raphtory:a%20b> <raphtory:%22x> .
<Raphtory:a> <raphtoryx:p> <raphtory-a:b> .
<urn:raphtory:a> <http://ex/p> <mailto:a@example.org> .
<http://ex/caf%C3%A9> <http://ex/p> <http://ex/café> .
<http://ex/é> <http://ex/p> <http://ex/\U0001F600> .
<http://ex/a> <http://ex/p> "x" .
<http://ex/a> <http://ex/p> "x"@en .
<http://ex/a> <http://ex/p> "042"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://ex/a> <http://ex/p> "<raphtory:a>" .
<http://ex/a> <http://ex/p> <http://ex/a> .
<http://ex/alice> <http://ex/a%2Fb> <http://ex/c%2Fd> .
<http://ex/alice> <http://ex/100%25> "1" .
<http://ex/bob> <http://ex/q?a=*&b=%3A> "3" .
"#;
    let triples: Vec<Triple> = RdfParser::from_format(NT.to_oxigraph())
        .for_reader(doc.as_bytes())
        .map(|q| q.unwrap().into())
        .collect();
    assert_eq!(triples.len(), 16);
    let reference = RdfGraph::new();
    for triple in &triples {
        reference.add_triple(1, triple).unwrap();
    }
    let names: BTreeSet<String> = reference.graph().nodes().iter().map(|n| n.name()).collect();
    assert!(names.contains("Alice Smith") && names.contains("café"));
    assert!(names.contains("Raphtory:a") && names.contains("raphtory-a:b"));
    let rg = RdfGraph::new();
    // one load per line, in the same order as the `add_triple` calls above
    for line in doc.lines() {
        rg.load_rdf(1, line.as_bytes(), NT, None, None).unwrap();
    }
    assert_graph_equal(rg.graph(), reference.graph());
    let rg = RdfGraph::new();
    assert_eq!(rg.load_rdf(1, doc.as_bytes(), NT, None, None).unwrap(), 16);
    assert_eq!(exported(&rg), exported(&reference));
}

#[test]
fn every_format_loads_and_retracts_the_same_triples() {
    let n_triples = "<http://ex/alice> <http://ex/knows> <http://ex/bob> .\n\
                     <http://ex/alice> <http://ex/name> \"Alice\" .\n";
    let turtle = "@prefix ex: <http://ex/> .\nex:alice ex:knows ex:bob ; ex:name \"Alice\" .\n";
    let rdf_xml = r#"<?xml version="1.0"?>
<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns:ex="http://ex/">
  <rdf:Description rdf:about="http://ex/alice">
    <ex:knows rdf:resource="http://ex/bob"/>
    <ex:name>Alice</ex:name>
  </rdf:Description>
</rdf:RDF>"#;
    let json_ld = r#"{
  "@id": "http://ex/alice",
  "http://ex/knows": {"@id": "http://ex/bob"},
  "http://ex/name": "Alice"
}"#;
    let expected: Vec<&str> = n_triples.lines().collect();

    for (doc, format) in [
        (n_triples, RdfFormat::NTriples),
        (n_triples, RdfFormat::NQuads),
        (turtle, RdfFormat::Turtle),
        (turtle, RdfFormat::TriG),
        (turtle, RdfFormat::N3),
        (rdf_xml, RdfFormat::RdfXml),
        (json_ld, RdfFormat::JsonLd),
    ] {
        let rg = RdfGraph::new();
        let loaded = rg.load_rdf(1, doc.as_bytes(), format, None, None).unwrap();
        assert_eq!(loaded, 2, "{format}");
        assert_eq!(exported(&rg), expected, "{format}");

        let retracted = rg
            .retract_rdf(5, doc.as_bytes(), format, None, None)
            .unwrap();
        assert_eq!(retracted, 2, "{format}");
        assert_eq!(rg.graph().at(4).count_edges(), 2, "{format}");
        assert_eq!(rg.graph().at(5).count_edges(), 0, "{format}");
    }
}

/// 2,500 triples over chunks of 1,000: the load spans three chunks, the retraction two.
#[test]
fn documents_larger_than_a_chunk_match_triple_by_triple_writes() {
    let line = |i: usize| {
        format!(
            "<http://ex/s{}> <http://ex/p{}> \"{i}\" .\n",
            i % 997,
            i % 5
        )
    };
    let loaded: String = (0..2_500).map(line).collect();
    let retracted: String = (0..2_500).step_by(2).map(line).collect();
    let reference = RdfGraph::new();
    for quad in RdfParser::from_format(NT.to_oxigraph()).for_reader(loaded.as_bytes()) {
        let triple: Triple = quad.unwrap().into();
        reference.add_triple(1, &triple).unwrap();
    }
    let expected = exported(&reference);

    // N-Triples is also Turtle, which takes the parser path that rebuilds every name
    for format in [NT, RdfFormat::Turtle] {
        let rg = RdfGraph::new();
        let count = rg
            .load_rdf(1, loaded.as_bytes(), format, None, Some(1000))
            .unwrap();
        assert_eq!(count, 2_500, "{format}");
        assert_eq!(exported(&rg), expected, "{format}");
        assert_eq!(rg.graph().at(1).count_edges(), 2_500, "{format}");

        let count = rg
            .retract_rdf(5, retracted.as_bytes(), format, None, Some(1000))
            .unwrap();
        assert_eq!(count, 1_250, "{format}");
        assert_eq!(rg.graph().at(5).count_edges(), 1_250, "{format}");
    }
}

/// The broken line is in the second chunk; the triples before it are written.
#[test]
fn an_error_after_the_first_chunk_keeps_the_triples_before_it() {
    let mut doc: String = (0..1_500)
        .map(|i| format!("<http://ex/s> <http://ex/p> \"{i}\" .\n"))
        .collect();
    doc.push_str("not a triple\n<http://ex/s> <http://ex/p> \"after\" .\n");

    let rg = RdfGraph::new();
    assert!(rg
        .load_rdf(1, doc.as_bytes(), NT, None, Some(1000))
        .is_err());
    assert_eq!(rg.graph().count_edges(), 1_500);
}
