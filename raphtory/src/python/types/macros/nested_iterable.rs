// Internal macro to create the struct for a nested iterable
macro_rules! py_nested_iterable_base {
    ($(#[$meta:meta])* $name:ident, $item:ty) => {
        py_nested_iterable_base!($(#[$meta])* $name, $item, $item);
    };
    ($(#[$meta:meta])* $name:ident, $item:ty, $pyitem:ty) => {
        $(#[$meta])*
        #[pyclass]
        pub struct $name($crate::python::types::iterable::NestedIterable<$item, $pyitem>);

        impl std::ops::Deref for $name {
            type Target = $crate::python::types::iterable::NestedIterable<$item, $pyitem>;

            fn deref(&self) -> &Self::Target {
                &self.0
            }
        }

        impl<F: Fn() -> It + Send + Sync + 'static, It: Iterator + Send + Sync + 'static> From<F>
            for $name
        where
            It::Item: Iterator + Send + Sync,
            <It::Item as Iterator>::Item: Into<$item> + Send + Sync,
        {
            fn from(value: F) -> Self {
                Self($crate::python::types::iterable::NestedIterable::new(
                    stringify!($name),
                    value,
                ))
            }
        }
    };
}

// Internal macro to create basic methods for a nested iterable
macro_rules! _py_nested_iterable_methods {
    ($name:ident, $pyitem:ty, $pytype:literal) => {
        py_iterable_base_methods!($name, $crate::python::utils::PyNestedGenericIterator);

        #[pymethods]
        impl $name {
            /// Materialise the nested iterable as a list of lists.
            ///
            /// Returns:
            #[doc = concat!("    list[list[", $pytype, "]]: One inner list per outer element.")]
            pub fn collect(&self) -> Vec<Vec<$pyitem>> {
                self.iter()
                    .map(|it| it.map(|v| v.into()).collect())
                    .collect()
            }
        }
    };
}

// Internal macro to add mean and sum methods to a nested iterable
macro_rules! _py_nested_numeric_methods {
    ($name:ident, $item:ty, $value_iterable:ty) => {
        #[pymethods]
        impl $name {
            /// Per-row sum of values (one entry per outer row, 0 for empty rows). An integer
            /// total that overflows wraps around, as in numpy.
            ///
            /// Returns:
            #[doc = concat!("    ", stringify!($value_iterable), ": The sum of each row.")]
            pub fn sum(&self) -> $value_iterable {
                let builder = self.builder.clone();
                (move || {
                    let iter: BoxedIter<$item> = Box::new(builder().map(|it| it.sum()));
                    iter
                })
                .into()
            }

            /// Per-row mean of values (one entry per outer row, NaN for empty rows).
            ///
            /// Returns:
            ///     Float64Iterable: The mean of each row.
            pub fn mean(&self) -> Float64Iterable {
                let builder = self.builder.clone();
                (move || {
                    let iter: BoxedIter<f64> = Box::new(builder().map(|it| it.mean()));
                    iter
                })
                .into()
            }
        }
    };
}

// Internal macro implementing max and min for a nested iterable of ordered values
macro_rules! _py_nested_ord_max_min_methods {
    ($name:ident, $item:ty, $option_value_iterable:ty) => {
        _py_nested_ord_max_min_methods!($name, $item, $option_value_iterable, Some, "");
    };
    // `present` turns an item into its value, or `None` when the value is missing
    ($name:ident, $item:ty, $option_value_iterable:ty, missing $present:expr) => {
        _py_nested_ord_max_min_methods!(
            $name,
            $item,
            $option_value_iterable,
            $present,
            " Missing values are left out."
        );
    };
    ($name:ident, $item:ty, $option_value_iterable:ty, $present:expr, $missing_doc:literal) => {
        #[pymethods]
        impl $name {
            #[doc = concat!("Per-row maximum value (or None for empty rows).", $missing_doc)]
            ///
            /// Returns:
            #[doc = concat!("    ", stringify!($option_value_iterable), ": The maximum of each row.")]
            fn max(&self) -> $option_value_iterable {
                let builder = self.builder.clone();
                (move || {
                    let iter: BoxedIter<Option<$item>> =
                        Box::new(builder().map(|it| it.filter_map($present).max().map(Into::into)));
                    iter
                })
                .into()
            }

            #[doc = concat!("Per-row minimum value (or None for empty rows).", $missing_doc)]
            ///
            /// Returns:
            #[doc = concat!("    ", stringify!($option_value_iterable), ": The minimum of each row.")]
            fn min(&self) -> $option_value_iterable {
                let builder = self.builder.clone();
                (move || {
                    let iter: BoxedIter<Option<$item>> =
                        Box::new(builder().map(|it| it.filter_map($present).min().map(Into::into)));
                    iter
                })
                .into()
            }
        }
    };
}

// Internal macro implementing max and min for a nested iterable of float values
macro_rules! _py_nested_float_max_min_methods {
    ($name:ident, $item:ty, $option_value_iterable:ty) => {
        #[pymethods]
        impl $name {
            /// Per-row maximum value (or None for empty rows).
            ///
            /// Returns:
            #[doc = concat!("    ", stringify!($option_value_iterable), ": The maximum of each row.")]
            fn max(&self) -> $option_value_iterable {
                let builder = self.builder.clone();
                (move || {
                    let iter: BoxedIter<Option<$item>> =
                        Box::new(builder().map(|it| it.max_by(|a, b| a.total_cmp(b))));
                    iter
                })
                .into()
            }

            /// Per-row minimum value (or None for empty rows).
            ///
            /// Returns:
            #[doc = concat!("    ", stringify!($option_value_iterable), ": The minimum of each row.")]
            fn min(&self) -> $option_value_iterable {
                let builder = self.builder.clone();
                (move || {
                    let iter: BoxedIter<Option<$item>> =
                        Box::new(builder().map(|it| it.min_by(|a, b| a.total_cmp(b))));
                    iter
                })
                .into()
            }
        }
    };
}

/// Create a nested Iterable
///
/// has `__iter__`, `__len__`, `__repr__` and `collect` methods
///
/// # Arguments
///
/// * `name` - The identifier for the new struct
/// * `item` - The type of `Item` for the wrapped iterator builder
/// * `pyitem` - The type of the python wrapper for `Item` (optional if `item` implements `IntoPy`, need Into<`pyitem`> to be implemented for `item`)
/// * `iter` - The python iterator wrapper that should be returned when calling `__iter__`
macro_rules! py_nested_iterable {
    ($(#[$meta:meta])* $name:ident, $item:ty => $pytype:literal) => {
        py_nested_iterable!($(#[$meta])* $name, $item, $item => $pytype);
    };
    ($(#[$meta:meta])* $name:ident, $item:ty, $pyitem:ty => $pytype:literal) => {
        py_nested_iterable_base!($(#[$meta])* $name, $item, $pyitem);
        _py_nested_iterable_methods!($name, $pyitem, $pytype);
    };
}

/// Create a nested Iterable for ordered types
///
/// Additionally has `min` and `max` methods compared to `py_nested_iterable`
///
/// # Arguments
///
/// * `name` - The identifier for the new struct
/// * `item` - The type of `Item` for the wrapped iterator builder
/// * `option_value_iterable` - The iterable to return for `max` and `min` (should have item type `Option<Item>`)
macro_rules! py_nested_ordered_iterable {
    ($(#[$meta:meta])* $name:ident, $item:ty, $option_value_iterable:ty => $pytype:literal) => {
        py_nested_iterable!($(#[$meta])* $name, $item => $pytype);
        _py_nested_ord_max_min_methods!($name, $item, $option_value_iterable);
    };
    ($(#[$meta:meta])* $name:ident, $item:ty, $option_value_iterable:ty => $pytype:literal, missing) => {
        py_nested_iterable!($(#[$meta])* $name, $item => $pytype);
        _py_nested_ord_max_min_methods!($name, $item, $option_value_iterable, missing std::convert::identity);
    };
}

/// Create a nested Iterable for numeric ordered types
///
/// Additionally has `mean` and `sum` methods compared to `py_nested_ordered_iterable`
///
/// # Arguments
///
/// * `name` - The identifier for the new struct
/// * `item` - The type of `Item` for the wrapped iterator builder
/// * `pyitem` - The type of the python wrapper for `Item` (optional if `item` implements `IntoPy`, need Into<`pyitem`> to be implemented for `item`)
/// * `iter` - The python iterator wrapper that should be returned when calling `__iter__`
/// * `value_iterable` - The iterable to return for `sum` and `mean`
/// * `option_value_iterable` - The iterable to return for `max` and `min` (should have item type `Option<Item>`)
macro_rules! py_nested_numeric_iterable {
    ($(#[$meta:meta])* $name:ident, $item:ty, $value_iterable:ty, $option_value_iterable:ty => $pytype:literal) => {
        py_nested_ordered_iterable!($(#[$meta])* $name, $item, $option_value_iterable => $pytype);
        _py_nested_numeric_methods!($name, $item, $value_iterable);
    };
}

/// Create a nested Iterable for float types
///
/// Same as `py_nested_numeric_iterable` but with special implementation of `max` and `min` for floats
///
/// # Arguments
///
/// * `name` - The identifier for the new struct
/// * `item` - The type of `Item` for the wrapped iterator builder
/// * `pyitem` - The type of the python wrapper for `Item` (optional if `item` implements `IntoPy`, need Into<`pyitem`> to be implemented for `item`)
/// * `iter` - The python iterator wrapper that should be returned when calling `__iter__`
/// * `value_iterable` - The iterable to return for `sum` and `mean`
/// * `option_value_iterable` - The iterable to return for `max` and `min` (should have item type `Option<Item>`)
#[allow(unused_macros)]
macro_rules! py_nested_float_iterable {
    ($(#[$meta:meta])* $name:ident, $item:ty, $value_iterable:ty, $option_value_iterable:ty => $pytype:literal) => {
        py_nested_iterable!($(#[$meta])* $name, $item => $pytype);
        _py_nested_numeric_methods!($name, $item, $value_iterable);
        _py_nested_float_max_min_methods!($name, $item, $option_value_iterable);
    };
}
