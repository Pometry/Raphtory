#[cfg(test)]
mod vector_tests {
    use raphtory::prelude::*;
    use raphtory_api::core::entities::properties::prop::Prop;
    use raphtory_vectors::{
        cache::{CachedEmbeddingModel, VectorCache},
        custom::serve_custom_embedding,
        embeddings::ModelConfig,
        storage::OpenAIEmbeddings,
        template::DocumentTemplate,
        vector_selection::noop_executor,
        vectorisable::Vectorisable,
        vectorised_graph::VectorisedGraph,
    };
    use std::time::Duration;

    const NO_PROPS: [(&str, Prop); 0] = [];

    fn fake_embedding(text: &str) -> Vec<f32> {
        println!("Creating fake embedding for {text}");
        vec![1.0, 0.0, 0.0]
    }

    async fn use_fake_model() -> CachedEmbeddingModel {
        use_fake_model_on_port(3070).await
    }

    // every test needs its own port, tests within a crate run concurrently
    async fn use_fake_model_on_port(port: u16) -> CachedEmbeddingModel {
        tokio::spawn(async move {
            let running = serve_custom_embedding(None, port, fake_embedding).await;
            running.wait().await;
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        VectorCache::in_memory()
            .openai(
                raphtory_vectors::embeddings::ModelConfig::OpenAI(OpenAIEmbeddings::new(
                    "whatever",
                    format!("http://localhost:{port}"),
                ))
                .with_dimension(10),
                None,
            )
            .await
            .unwrap()
    }

    fn custom_template() -> DocumentTemplate {
        DocumentTemplate {
            node_template: Some(
                "{{ name}} is a {{ node_type }} aged {{ properties.age }}".to_owned(),
            ),
            edge_template: Some(
                "{{ src.name }} appeared with {{ dst.name}} in lines: {{ history|join(', ') }}"
                    .to_owned(),
            ),
        }
    }

    // TODO: bring this back
    // the point of this test was double-checking when the same query comes in again,
    // the cached result is used intead of calling the model again
    // I need to find an alternative way
    // might be having an embedding model that always returns something to "raphtory"
    // but only returns some answer the first time it gets some text,  errors out the second time
    // Another option might be having a model that returns always the same embedding for "raphtory"
    // but increments for the rest of the texts
    // can then validate the answer didn't change, which means the cache was used
    //
    // fn panicking_embedding(_text: &str) -> Vec<f32> {
    //     panic!("embedding function was called")
    // }
    //
    // async fn use_panicking_model_config() -> OpenAIEmbeddings {
    //     tokio::spawn(async {
    //         serve_custom_embedding(None, 3071, panicking_embedding).await;
    //     });
    //     OpenAIEmbeddings::new("whatever", "http://localhost:3071")
    // }
    //
    // #[tokio::test]
    // async fn test_embedding_cache() {
    //     let template = custom_template();
    //     let g = Graph::new();
    //     g.add_node(0, "test", NO_PROPS, None).unwrap();
    //
    //     let path = PathBuf::from("/tmp/raphtory/very/deep/path/embedding-cache-test");
    //     let _ = remove_dir_all(&path);
    //     let config = use_panicking_model_config().await;
    //
    //     let cache = VectorCache::on_disk(&path).await.unwrap();
    //     let model = cache.openai(config).await.unwrap();
    //     g.vectorise(model, template.clone(), None, false)
    //         .await
    //         .unwrap();
    //
    //     // the following uses the embeddings from the cache, so it doesn't call the panicking
    //     // embedding, which would make the test fail
    //     let cache = VectorCache::on_disk(&path).await.unwrap();
    //     let model = cache
    //         .cache_model(
    //             EmbeddingModel::custom(panicking_embedding)
    //                 .sampled()
    //                 .await
    //                 .unwrap(),
    //         )
    //         .await
    //         .unwrap();
    //     g.vectorise(model, template, None, false).await.unwrap();
    // }

    #[tokio::test]
    async fn test_empty_graph() {
        let template = custom_template();
        let g = Graph::new();
        let model = use_fake_model().await;
        let vectors = g.vectorise(model, template, None, false).await.unwrap();
        let embedding = vectors.embed_text("whatever").await.unwrap();
        let mut selection = vectors
            .entities_by_similarity(&embedding, 10, None)
            .execute()
            .await
            .unwrap();
        selection
            .expand_entities_by_similarity(&embedding, 10, None, noop_executor)
            .await
            .unwrap();
        selection.expand(2, None);
        let docs = selection.get_documents().await.unwrap();
        assert!(docs.is_empty())
    }

    #[tokio::test]
    async fn test_vectorise_twice_on_the_same_path() {
        let template = custom_template();
        let g = Graph::new();
        g.add_node(
            0,
            "Frodo",
            [("age".to_string(), Prop::str("30"))],
            Some("hobbit"),
            None,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let model = use_fake_model_on_port(3072).await;

        g.vectorise(model.clone(), template.clone(), Some(dir.path()), false)
            .await
            .unwrap();
        let vectors = g
            .vectorise(model, template, Some(dir.path()), false)
            .await
            .unwrap();

        let embedding = vectors.embed_text("whatever").await.unwrap();
        let docs = vectors
            .nodes_by_similarity(&embedding, 10, None)
            .execute()
            .await
            .unwrap()
            .get_documents()
            .await
            .unwrap();
        assert_eq!(docs.len(), 1);
    }

    #[test]
    fn test_node_into_doc() {
        let g = Graph::new();
        g.add_node(
            0,
            "Frodo",
            [("age".to_string(), Prop::str("30"))],
            Some("hobbit"),
            None,
        )
        .unwrap();

        let template = custom_template();
        let content: String = template.node(g.node("Frodo").unwrap()).unwrap();
        let expected_content = "Frodo is a hobbit aged 30";
        assert_eq!(&content, expected_content);
    }

    #[test]
    fn test_edge_into_doc() {
        let g = Graph::new();
        g.add_edge(0, "Frodo", "Gandalf", NO_PROPS, Some("talk to"))
            .unwrap();

        let template = custom_template();
        let content: String = template
            .edge(g.edge("Frodo", "Gandalf").unwrap().as_ref())
            .unwrap();
        let expected_content = "Frodo appeared with Gandalf in lines: 0";
        assert_eq!(&content, expected_content);
    }

    #[ignore = "this test needs an OpenAI API key to run"]
    #[tokio::test]
    async fn test_vector_store() {
        let template = custom_template();
        let g = Graph::new();
        g.add_node(
            0,
            "Gandalf",
            [
                ("type".to_string(), Prop::str("wizard")),
                ("age".to_string(), Prop::str("120")),
            ],
            None,
            None,
        )
        .unwrap();
        g.add_node(
            0,
            "Frodo",
            [
                ("type".to_string(), Prop::str("hobbit")),
                ("age".to_string(), Prop::str("30")),
            ],
            None,
            None,
        )
        .unwrap();
        g.add_edge(0, "Frodo", "Gandalf", NO_PROPS, Some("talk to"))
            .unwrap();
        g.add_node(
            2,
            "Aragorn",
            [
                ("type".to_string(), Prop::str("human")),
                ("age".to_string(), Prop::str("40")),
            ],
            None,
            None,
        )
        .unwrap();

        dotenvy::dotenv().ok();

        let model = VectorCache::in_memory()
            .openai(
                ModelConfig::OpenAI(OpenAIEmbeddings::empty("text-embedding-3-small"))
                    .with_dimension(10),
                None,
            )
            .await
            .unwrap();

        let vectors = g.vectorise(model, template, None, false).await.unwrap();

        let query = "Find a magician".to_owned();
        let embedding = vectors.embed_text(query).await.unwrap();
        let docs = vectors
            .nodes_by_similarity(&embedding, 1, None)
            .execute()
            .await
            .unwrap()
            .get_documents()
            .await
            .unwrap();
        // TODO: use the ids instead in all of these cases
        assert!(docs[0].content.contains("Gandalf is a wizard"));

        let query = "Find a young person".to_owned();
        let embedding = vectors.embed_text(query).await.unwrap();
        let docs = vectors
            .nodes_by_similarity(&embedding, 1, None)
            .execute()
            .await
            .unwrap()
            .get_documents()
            .await
            .unwrap();
        assert!(docs[0].content.contains("Frodo is a hobbit")); // this fails when using gte-small

        // with window!
        let query = "Find a young person".to_owned();
        let embedding = vectors.embed_text(query).await.unwrap();
        let docs = vectors
            .nodes_by_similarity(&embedding, 1, Some((1, 3)))
            .execute()
            .await
            .unwrap()
            .get_documents()
            .await
            .unwrap();
        assert!(!docs[0].content.contains("Frodo is a hobbit")); // this fails when using gte-small

        let query = "Has anyone appeared with anyone else?".to_owned();
        let embedding = vectors.embed_text(query).await.unwrap();
        let docs = vectors
            .edges_by_similarity(&embedding, 1, None)
            .execute()
            .await
            .unwrap()
            .get_documents()
            .await
            .unwrap();
        assert!(docs[0].content.contains("Frodo appeared with Gandalf"));
    }

    // Pometry/Raphtory#2990: on a vectorised graph every node write commits its own lance fragment

    fn doc_template() -> DocumentTemplate {
        DocumentTemplate {
            node_template: Some("{{ properties.doc }}".to_owned()),
            edge_template: None,
        }
    }

    fn add_doc_node(g: &Graph, name: &str) {
        g.add_node(0, name, [("doc", Prop::str(format!("{name} doc")))], None, None)
            .unwrap();
    }

    /// A graph of 30 nodes vectorised in one pass, with its index under the returned dir.
    async fn vectorised_graph(port: u16) -> (Graph, VectorisedGraph<Graph>, tempfile::TempDir) {
        let g = Graph::new();
        for i in 0..30 {
            add_doc_node(&g, &format!("old{i}"));
        }
        let dir = tempfile::tempdir().unwrap();
        let model = use_fake_model_on_port(port).await;
        let vectors = g
            .vectorise(model, doc_template(), Some(dir.path()), false)
            .await
            .unwrap();
        (g, vectors, dir)
    }

    async fn fragments(dir: &std::path::Path, table: &str) -> usize {
        let db = lancedb::connect(&dir.join("db").display().to_string())
            .execute()
            .await
            .unwrap();
        let names = db.table_names().execute().await.unwrap();
        let name = names.iter().find(|n| n.starts_with(table)).unwrap();
        let table = db.open_table(name).execute().await.unwrap();
        table.stats().await.unwrap().fragment_stats.num_fragments
    }

    /// Adds 30 nodes one write at a time, as the GraphQL `addNode` mutation does.
    async fn add_nodes_one_by_one(g: &Graph, vectors: &VectorisedGraph<Graph>) {
        for i in 0..30 {
            let name = format!("new{i}");
            add_doc_node(g, &name);
            vectors.update_nodes(vec![name.as_str()]).await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_single_node_writes_do_not_each_add_a_fragment() {
        let (g, vectors, dir) = vectorised_graph(3073).await;

        let before = fragments(dir.path(), "nodes").await;
        add_nodes_one_by_one(&g, &vectors).await;
        // a search has to see buffered vectors too: reads save the buffer first
        let embedding = vectors.embed_text("doc").await.unwrap();
        let docs = vectors
            .nodes_by_similarity(&embedding, 100, None)
            .execute()
            .await
            .unwrap()
            .get_documents()
            .await
            .unwrap();
        assert_eq!(docs.len(), 60);
        let single = fragments(dir.path(), "nodes").await - before;

        let names: Vec<_> = (0..30).map(|i| format!("batch{i}")).collect();
        names.iter().for_each(|name| add_doc_node(&g, name));
        let before = fragments(dir.path(), "nodes").await;
        vectors
            .update_nodes(names.iter().map(String::as_str).collect())
            .await
            .unwrap();
        vectors.flush().await.unwrap();
        let batched = fragments(dir.path(), "nodes").await - before;

        assert!(
            single <= batched,
            "30 single-node writes added {single} fragments, one batch of 30 added {batched}"
        );
    }

    #[tokio::test]
    async fn test_write_that_keeps_the_document_adds_no_fragment() {
        let (g, vectors, dir) = vectorised_graph(3074).await;

        let before = fragments(dir.path(), "nodes").await;
        // `other` is not in the template, so the node's document doesn't change
        g.add_node(1, "old0", [("other", Prop::I64(1))], None, None)
            .unwrap();
        vectors.update_nodes(vec!["old0"]).await.unwrap();

        assert_eq!(fragments(dir.path(), "nodes").await, before);
    }

    #[tokio::test]
    async fn test_edge_write_saves_only_when_the_document_changes() {
        let g = Graph::new();
        g.add_edge(0, "a", "b", [("doc", Prop::str("first"))], None)
            .unwrap();
        // a second row, so rewriting a-b leaves the first fragment in place and adds one
        g.add_edge(0, "c", "d", [("doc", Prop::str("other"))], None)
            .unwrap();
        let template = DocumentTemplate {
            node_template: None,
            edge_template: Some("{{ properties.doc }}".to_owned()),
        };
        let dir = tempfile::tempdir().unwrap();
        let model = use_fake_model_on_port(3076).await;
        let vectors = g
            .vectorise(model, template, Some(dir.path()), false)
            .await
            .unwrap();

        let before = fragments(dir.path(), "edges").await;
        g.add_edge(1, "a", "b", [("other", Prop::I64(1))], None)
            .unwrap();
        vectors.update_edges(vec![("a", "b")]).await.unwrap();
        assert_eq!(fragments(dir.path(), "edges").await, before);

        g.add_edge(2, "a", "b", [("doc", Prop::str("second"))], None)
            .unwrap();
        vectors.update_edges(vec![("a", "b")]).await.unwrap();
        vectors.flush().await.unwrap();
        assert_eq!(fragments(dir.path(), "edges").await, before + 1);
    }

    #[tokio::test]
    async fn test_optimize_index_merges_small_fragments() {
        let (g, vectors, dir) = vectorised_graph(3075).await;
        add_nodes_one_by_one(&g, &vectors).await;

        vectors.optimize_index().await.unwrap();

        assert_eq!(fragments(dir.path(), "nodes").await, 1);
    }
}
