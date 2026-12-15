//! Lives in its own test binary because it sets a process-wide environment variable.
use oxigraph::io::RdfParser;
use raphtory::prelude::*;
use raphtory_rdf::{RdfFormat, RdfGraph, Triple};

const NT: RdfFormat = RdfFormat::NTriples;

fn exported(rg: &RdfGraph) -> Vec<String> {
    let mut out = Vec::new();
    rg.to_rdf(&mut out, NT).unwrap();
    let mut lines: Vec<String> = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    lines.sort();
    lines
}

/// 2,500 triples over chunks of 1,000: the load spans three chunks, the retraction two.
#[test]
fn documents_larger_than_a_chunk_load_and_retract() {
    // SAFETY: the only test in this binary, so nothing else reads the environment.
    unsafe { std::env::set_var("RAPHTORY_RDF_CHUNK_ROWS", "1000") };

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
    for quad in
        RdfParser::from_format(oxigraph::io::RdfFormat::NTriples).for_reader(loaded.as_bytes())
    {
        let triple: Triple = quad.unwrap().into();
        reference.add_triple(1, &triple).unwrap();
    }
    let expected = exported(&reference);

    // N-Triples is also Turtle, which takes the parser path that rebuilds every name
    for format in [NT, RdfFormat::Turtle] {
        let rg = RdfGraph::new();
        let count = rg.load_rdf(1, loaded.as_bytes(), format, None).unwrap();
        assert_eq!(count, 2_500, "{format}");
        assert_eq!(exported(&rg), expected, "{format}");
        assert_eq!(rg.graph().at(1).count_edges(), 2_500, "{format}");

        let count = rg
            .retract_rdf(5, retracted.as_bytes(), format, None)
            .unwrap();
        assert_eq!(count, 1_250, "{format}");
        assert_eq!(rg.graph().at(5).count_edges(), 1_250, "{format}");
    }

    // a broken line in the second chunk: the triples before it are written
    let mut doc: String = (0..1_500)
        .map(|i| format!("<http://ex/s> <http://ex/p> \"{i}\" .\n"))
        .collect();
    doc.push_str("not a triple\n<http://ex/s> <http://ex/p> \"after\" .\n");
    let rg = RdfGraph::new();
    assert!(rg.load_rdf(1, doc.as_bytes(), NT, None).is_err());
    assert_eq!(rg.graph().count_edges(), 1_500);
}
