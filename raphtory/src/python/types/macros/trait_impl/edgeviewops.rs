/// Macro for implementing all the LayerOps methods on a python wrapper
///
/// # Arguments
/// * obj: The struct the methods should be implemented for
/// * field: The name of the struct field holding the rust struct implementing `LayerOps`
/// * base_type: The rust type of `field` (note that `<$base_type as LayerOps<'static>>::LayeredViewType`
///   should have an `IntoPyObject` implementation)
/// * name: The name of the object that appears in the docstring
/// * exploded: The name of the python class `explode()` and `explode_layers()` return
/// * nodes: The name of the python class `src`, `dst` and `nbr` return
macro_rules! impl_edgeviewops {
    ($obj:ident, $field:ident, $base_type:ty, $name:literal, $returns:literal, $nodes:literal) => {
        impl_timeops!($obj, $field, $base_type, $name);
        impl_filter_ops!($obj<$base_type>, $field, $name);
        impl_layerops!($obj, $field, $base_type, $name);
        impl_repr!($obj, $field);

        #[pymethods]
        impl $obj {
            /// Returns the source node of the edge.
            ///
            /// Returns:
            #[doc = concat!("     ", $nodes, ": The source node of the edge(s).")]
            #[getter]
            fn src(&self) -> <$base_type as $crate::db::api::view::EdgeViewOps<'static>>::Nodes {
                self.$field.src()
            }

            /// Returns the destination node of the edge.
            ///
            /// Returns:
            #[doc = concat!("     ", $nodes, ": The destination node of the edge(s).")]
            #[getter]
            fn dst(&self) -> <$base_type as $crate::db::api::view::EdgeViewOps<'static>>::Nodes {
                self.$field.dst()
            }

            /// Returns the node at the other end of the edge (same as `dst()` for out-edges and `src()` for in-edges)
            ///
            /// Returns:
            #[doc = concat!("     ", $nodes, ": The node at the other end of the edge(s).")]
            #[getter]
            fn nbr(&self) -> <$base_type as $crate::db::api::view::EdgeViewOps<'static>>::Nodes {
                self.$field.nbr()
            }

            /// Explodes returns an edge object for each update within the original edge.
            ///
            /// Returns:
            #[doc = concat!("    ", $returns, ": One edge per update.")]
            fn explode(
                &self,
            ) -> <$base_type as $crate::db::api::view::EdgeViewOps<'static>>::Exploded {
                self.$field.explode()
            }

            /// Explode layers returns an edge object for each layer within the original edge. These new edge object contains only updates from respective layers.
            ///
            /// Returns:
            #[doc = concat!("    ", $returns, ": One edge per layer.")]
            fn explode_layers(
                &self,
            ) -> <$base_type as $crate::db::api::view::EdgeViewOps<'static>>::Exploded {
                self.$field.explode_layers()
            }
        }
    };
}
