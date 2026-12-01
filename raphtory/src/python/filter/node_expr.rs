use crate::{
    db::graph::views::filter::model::{
        expr::{
            builder::{EntityAggOps, NodeFilterFactory},
            Chain, EdgeExpr, EdgeLeaf, ExplodedEdgeExpr, ExplodedEdgeLeaf, Expr, FilterExpr, Leaf,
            NodeExpr, NodeLeaf, PropertyTerm,
        },
        filter_operator::{BinaryOp, StringOp, UnaryOp},
        node_filter::NodeFilter,
        EntityExprFilterOps, PropertyExprFactory, ViewWrapOps,
    },
    python::{
        filter::{
            filter_expr::{ExprOrFilter, PyFilterExpr},
            repr,
        },
        graph::node_state::PyOutputNodeState,
        types::{iterable::FromIterable, repr::Repr},
    },
};
use pyo3::{
    exceptions::{PyTypeError, PyValueError},
    prelude::*,
    IntoPyObjectExt,
};
use raphtory_api::core::{
    entities::{properties::prop::Prop, GID},
    storage::timeindex::EventTime,
};

/// An expression over one kind of entity. Which kind is fixed by where the
/// chain started (`filter.Node`, `filter.Edge`, `filter.ExplodedEdge`), so
/// the tree it holds is the entity's own.
#[derive(Clone)]
pub(crate) enum Typed {
    Node(NodeExpr),
    Edge(EdgeExpr),
    ExplodedEdge(ExplodedEdgeExpr),
}

/// The same construction on the expression, whatever its entity.
macro_rules! map_typed {
    ($typed:expr, |$e:ident| $body:expr) => {
        match $typed {
            Typed::Node($e) => Typed::Node($body),
            Typed::Edge($e) => Typed::Edge($body),
            Typed::ExplodedEdge($e) => Typed::ExplodedEdge($body),
        }
    };
}

/// A construction over two expressions of the same entity; a mix is refused.
macro_rules! zip_typed {
    ($a:expr, $b:expr, |$l:ident, $r:ident| $body:expr) => {
        match ($a, $b) {
            (Typed::Node($l), Typed::Node($r)) => Ok(Typed::Node($body)),
            (Typed::Edge($l), Typed::Edge($r)) => Ok(Typed::Edge($body)),
            (Typed::ExplodedEdge($l), Typed::ExplodedEdge($r)) => Ok(Typed::ExplodedEdge($body)),
            (a, b) => Err(mixed(&a, &b)),
        }
    };
}

fn mixed(a: &Typed, b: &Typed) -> PyErr {
    PyTypeError::new_err(format!(
        "cannot combine {} expression with {} expression",
        a.entity(),
        b.entity()
    ))
}

impl Typed {
    fn entity(&self) -> &'static str {
        match self {
            Typed::Node(_) => "a node",
            Typed::Edge(_) => "an edge",
            Typed::ExplodedEdge(_) => "an exploded edge",
        }
    }

    /// Refuses `value` under `op` where it is written when the expression's type is known.
    fn check_value(&self, op: BinaryOp, value: &Prop) -> PyResult<()> {
        match self {
            Typed::Node(e) => e.check_value(op, value),
            Typed::Edge(e) => e.check_value(op, value),
            Typed::ExplodedEdge(e) => e.check_value(op, value),
        }
        .map_err(|e| PyTypeError::new_err(e.to_string()))
    }

    /// Refuses `value` as a string operator's operand where it is written.
    fn check_string(&self, value: &Prop) -> PyResult<()> {
        match self {
            Typed::Node(e) => e.check_string(value),
            Typed::Edge(e) => e.check_string(value),
            Typed::ExplodedEdge(e) => e.check_string(value),
        }
        .map_err(|e| PyTypeError::new_err(e.to_string()))
    }

    /// Refuses the presence test `op` on an expression that always has a value.
    fn check_nullable(&self, op: UnaryOp) -> PyResult<()> {
        match self {
            Typed::Node(e) => e.check_nullable(op),
            Typed::Edge(e) => e.check_nullable(op),
            Typed::ExplodedEdge(e) => e.check_nullable(op),
        }
        .map_err(|e| PyTypeError::new_err(e.to_string()))
    }

    /// Refuses `any()`/`all()` where it is written when the expression's type is known.
    fn check_qualifiable(&self) -> PyResult<()> {
        match self {
            Typed::Node(e) => e.check_qualifiable(),
            Typed::Edge(e) => e.check_qualifiable(),
            Typed::ExplodedEdge(e) => e.check_qualifiable(),
        }
        .map_err(|e| PyTypeError::new_err(e.to_string()))
    }

    /// The filter this boolean expression is, on its entity.
    pub(crate) fn into_filter(self) -> FilterExpr {
        match self {
            Typed::Node(e) => NodeLeaf::filter(e),
            Typed::Edge(e) => EdgeLeaf::filter(e),
            Typed::ExplodedEdge(e) => ExplodedEdgeLeaf::filter(e),
        }
    }
}

impl From<NodeExpr> for Typed {
    fn from(expr: NodeExpr) -> Self {
        Typed::Node(expr)
    }
}

impl From<EdgeExpr> for Typed {
    fn from(expr: EdgeExpr) -> Self {
        Typed::Edge(expr)
    }
}

impl From<ExplodedEdgeExpr> for Typed {
    fn from(expr: ExplodedEdgeExpr) -> Self {
        Typed::ExplodedEdge(expr)
    }
}

/// A value expression: a field, degree, property, metadata entry, an aggregate
/// over one, or a boolean built from them. Comparing it to a value or to another
/// expression gives a boolean `Expr`, which is a filter on its entity.
///
/// `~` on a boolean is the opposite boolean: a node without the property fails
/// `property("score") > 4`, so it passes `~(property("score") > 4)`.
#[pyclass(
    frozen,
    subclass,
    name = "Expr",
    module = "raphtory.filter",
    from_py_object
)]
#[derive(Clone)]
pub struct PyExpr(pub(crate) Typed);

/// A property term, which can switch to the property's history with `temporal()`.
#[pyclass(
    frozen,
    extends = PyExpr,
    name = "PropertyExpr",
    module = "raphtory.filter",
    from_py_object
)]
#[derive(Clone)]
pub struct PyPropertyExpr(TypedTerm);

/// A property term of one kind of entity, kept as the term so either form,
/// the latest value or the history, is built by the Rust builder when asked.
#[derive(Clone)]
enum TypedTerm {
    Node(PropertyTerm<NodeLeaf>),
    Edge(PropertyTerm<EdgeLeaf>),
    ExplodedEdge(PropertyTerm<ExplodedEdgeLeaf>),
}

impl TypedTerm {
    /// The property's latest value.
    fn latest(&self) -> Typed {
        match self {
            TypedTerm::Node(term) => Expr::from(term.clone()).into(),
            TypedTerm::Edge(term) => Expr::from(term.clone()).into(),
            TypedTerm::ExplodedEdge(term) => Expr::from(term.clone()).into(),
        }
    }

    /// The property's history.
    fn temporal(&self) -> Typed {
        match self {
            TypedTerm::Node(term) => term.clone().temporal().into(),
            TypedTerm::Edge(term) => term.clone().temporal().into(),
            TypedTerm::ExplodedEdge(term) => term.clone().temporal().into(),
        }
    }
}

impl From<PropertyTerm<NodeLeaf>> for PyPropertyExpr {
    fn from(term: PropertyTerm<NodeLeaf>) -> Self {
        PyPropertyExpr(TypedTerm::Node(term))
    }
}

impl From<PropertyTerm<EdgeLeaf>> for PyPropertyExpr {
    fn from(term: PropertyTerm<EdgeLeaf>) -> Self {
        PyPropertyExpr(TypedTerm::Edge(term))
    }
}

impl From<PropertyTerm<ExplodedEdgeLeaf>> for PyPropertyExpr {
    fn from(term: PropertyTerm<ExplodedEdgeLeaf>) -> Self {
        PyPropertyExpr(TypedTerm::ExplodedEdge(term))
    }
}

impl<'py> IntoPyObject<'py> for PyPropertyExpr {
    type Target = PyPropertyExpr;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let parent = PyExpr(self.0.latest());
        Bound::new(py, (self, parent))
    }
}

/// Accepts either another expression or a plain python value (a constant) on
/// the right-hand side of comparison and string operators.
#[derive(FromPyObject)]
enum ExprOrValue {
    Expr(PyExpr),
    Value(Prop),
}

impl PyExpr {
    fn compare(&self, op: BinaryOp, other: ExprOrValue) -> PyResult<PyExpr> {
        match other {
            ExprOrValue::Expr(e) => {
                Ok(PyExpr(zip_typed!(self.0.clone(), e.0, |l, r| l.cmp(op, r))?))
            }
            ExprOrValue::Value(v) => {
                self.0.check_value(op, &v)?;
                Ok(PyExpr(map_typed!(self.0.clone(), |e| e.cmp(op, v))))
            }
        }
    }

    fn string_op(&self, op: StringOp, other: ExprOrValue) -> PyResult<PyExpr> {
        match other {
            ExprOrValue::Expr(e) => Ok(PyExpr(
                zip_typed!(self.0.clone(), e.0, |l, r| l.string(op, r))?
            )),
            ExprOrValue::Value(v) => {
                self.0.check_string(&v)?;
                Ok(PyExpr(map_typed!(self.0.clone(), |e| e.string(op, v))))
            }
        }
    }

    fn presence(&self, none: bool, op: UnaryOp) -> PyResult<PyExpr> {
        self.0.check_nullable(op)?;
        Ok(PyExpr(map_typed!(self.0.clone(), |e| if none {
            e.is_none()
        } else {
            e.is_some()
        })))
    }

    /// `&` / `|` with another expression of the same entity stays an
    /// expression; with a filter, or across entities, it is a filter.
    fn combine<'py>(
        &self,
        py: Python<'py>,
        other: ExprOrFilter,
        all: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let ExprOrFilter::Expr(other) = &other {
            let joined = zip_typed!(self.0.clone(), other.0.clone(), |l, r| if all {
                Expr::And(vec![l, r])
            } else {
                Expr::Or(vec![l, r])
            });
            if let Ok(joined) = joined {
                return PyExpr(joined).into_bound_py_any(py);
            }
        }
        let other = other.into_filter();
        let mine = self.0.clone().into_filter();
        let filter = if all {
            FilterExpr::And(vec![mine, other])
        } else {
            FilterExpr::Or(vec![mine, other])
        };
        PyFilterExpr(filter).into_bound_py_any(py)
    }
}

#[pymethods]
impl PyExpr {
    fn __eq__(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.compare(BinaryOp::Eq, other)
    }

    fn __ne__(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.compare(BinaryOp::Ne, other)
    }

    fn __lt__(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.compare(BinaryOp::Lt, other)
    }

    fn __le__(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.compare(BinaryOp::Le, other)
    }

    fn __gt__(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.compare(BinaryOp::Gt, other)
    }

    fn __ge__(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.compare(BinaryOp::Ge, other)
    }

    /// `self == other`, as a method, so a qualifier can follow without brackets:
    /// `filter.Node.property("p").temporal().eq(3).any()`.
    ///
    /// Arguments:
    ///     other (Prop | filter.Expr): The value or expression to compare with.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn eq(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.compare(BinaryOp::Eq, other)
    }

    /// `self != other`, as a method.
    ///
    /// Arguments:
    ///     other (Prop | filter.Expr): The value or expression to compare with.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn ne(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.compare(BinaryOp::Ne, other)
    }

    /// `self < other`, as a method.
    ///
    /// Arguments:
    ///     other (Prop | filter.Expr): The value or expression to compare with.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn lt(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.compare(BinaryOp::Lt, other)
    }

    /// `self <= other`, as a method.
    ///
    /// Arguments:
    ///     other (Prop | filter.Expr): The value or expression to compare with.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn le(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.compare(BinaryOp::Le, other)
    }

    /// `self > other`, as a method.
    ///
    /// Arguments:
    ///     other (Prop | filter.Expr): The value or expression to compare with.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn gt(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.compare(BinaryOp::Gt, other)
    }

    /// `self >= other`, as a method.
    ///
    /// Arguments:
    ///     other (Prop | filter.Expr): The value or expression to compare with.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn ge(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.compare(BinaryOp::Ge, other)
    }

    /// Checks whether the string value starts with the given prefix.
    ///
    /// Arguments:
    ///     other (str | filter.Expr): The prefix, or an expression giving it.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn starts_with(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.string_op(StringOp::StartsWith, other)
    }

    /// Checks whether the string value ends with the given suffix.
    ///
    /// Arguments:
    ///     other (str | filter.Expr): The suffix, or an expression giving it.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn ends_with(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.string_op(StringOp::EndsWith, other)
    }

    /// Checks whether the string value contains the given substring.
    ///
    /// Arguments:
    ///     other (str | filter.Expr): The substring, or an expression giving it.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn contains(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.string_op(StringOp::Contains, other)
    }

    /// Checks whether the string value does **not** contain the given substring.
    ///
    /// Arguments:
    ///     other (str | filter.Expr): The substring, or an expression giving it.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn not_contains(&self, other: ExprOrValue) -> PyResult<PyExpr> {
        self.string_op(StringOp::NotContains, other)
    }

    /// Checks whether the string value is within a Levenshtein distance of the given text.
    ///
    /// Arguments:
    ///     other (str | filter.Expr): The text to match, or an expression giving it.
    ///     levenshtein_distance (int): Maximum edit distance for a match.
    ///     prefix_match (bool): Whether a prefix match within the distance also passes.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn fuzzy_search(
        &self,
        other: ExprOrValue,
        levenshtein_distance: usize,
        prefix_match: bool,
    ) -> PyResult<PyExpr> {
        self.string_op(
            StringOp::FuzzySearch {
                levenshtein_distance,
                prefix_match,
            },
            other,
        )
    }

    /// Checks whether the value is contained within the given values.
    ///
    /// Arguments:
    ///     values (list[Prop]): Values to match against.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn is_in(&self, values: FromIterable<Prop>) -> PyExpr {
        PyExpr(map_typed!(self.0.clone(), |e| e.is_in(values)))
    }

    /// Checks whether the value is **not** contained within the given values.
    ///
    /// Arguments:
    ///     values (list[Prop]): Values to exclude.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn is_not_in(&self, values: FromIterable<Prop>) -> PyExpr {
        PyExpr(map_typed!(self.0.clone(), |e| e.is_not_in(values)))
    }

    /// Checks whether the value is present.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn is_some(&self) -> PyResult<PyExpr> {
        self.presence(false, UnaryOp::IsSome)
    }

    /// Checks whether the value is missing.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn is_none(&self) -> PyResult<PyExpr> {
        self.presence(true, UnaryOp::IsNone)
    }

    /// Requires that **any** element matches. Follows a comparison against a
    /// list-like value (a temporal history or a list property):
    /// `(filter.Node.property("p").temporal() > 4).any()`.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn any(&self) -> PyResult<PyExpr> {
        self.0.check_qualifiable()?;
        Ok(PyExpr(map_typed!(self.0.clone(), |e| e.any())))
    }

    /// Requires that **all** elements match. Follows a comparison against a
    /// list-like value (a temporal history or a list property):
    /// `(filter.Node.property("p").temporal() > 4).all()`.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn all(&self) -> PyResult<PyExpr> {
        self.0.check_qualifiable()?;
        Ok(PyExpr(map_typed!(self.0.clone(), |e| e.all())))
    }

    /// Sums the elements when the value is numeric and list-like.
    ///
    /// Returns:
    ///     filter.Expr: The derived value, to compare with a value.
    fn sum(&self) -> PyExpr {
        PyExpr(map_typed!(self.0.clone(), |e| e.sum()))
    }

    /// Averages the elements when the value is numeric and list-like.
    ///
    /// Returns:
    ///     filter.Expr: The derived value, to compare with a value.
    fn avg(&self) -> PyExpr {
        PyExpr(map_typed!(self.0.clone(), |e| e.avg()))
    }

    /// Selects the minimum element when the value is list-like.
    ///
    /// Returns:
    ///     filter.Expr: The derived value, to compare with a value.
    fn min(&self) -> PyExpr {
        PyExpr(map_typed!(self.0.clone(), |e| e.min()))
    }

    /// Selects the maximum element when the value is list-like.
    ///
    /// Returns:
    ///     filter.Expr: The derived value, to compare with a value.
    fn max(&self) -> PyExpr {
        PyExpr(map_typed!(self.0.clone(), |e| e.max()))
    }

    /// Selects the first element of each innermost list. On the history of a
    /// list-valued property that is one answer per update; `earliest()` picks
    /// the first update instead.
    ///
    /// Returns:
    ///     filter.Expr: The derived value, to compare with a value.
    fn first(&self) -> PyExpr {
        PyExpr(map_typed!(self.0.clone(), |e| e.first()))
    }

    /// Selects the last element of each innermost list. On the history of a
    /// list-valued property that is one answer per update; `latest()` picks
    /// the last update instead.
    ///
    /// Returns:
    ///     filter.Expr: The derived value, to compare with a value.
    fn last(&self) -> PyExpr {
        PyExpr(map_typed!(self.0.clone(), |e| e.last()))
    }

    /// Selects the number of elements of each innermost list.
    ///
    /// Returns:
    ///     filter.Expr: The derived value, to compare with a value.
    fn len(&self) -> PyExpr {
        PyExpr(map_typed!(self.0.clone(), |e| e.len()))
    }

    /// The earliest update of a temporal history, whatever its type: on a
    /// list-valued property that is the whole first list.
    ///
    /// Returns:
    ///     filter.Expr: The derived value, to compare with a value.
    fn earliest(&self) -> PyExpr {
        PyExpr(map_typed!(self.0.clone(), |e| e.earliest()))
    }

    /// The latest update of a temporal history, whatever its type: on a
    /// list-valued property that is the whole last list.
    ///
    /// Returns:
    ///     filter.Expr: The derived value, to compare with a value.
    fn latest(&self) -> PyExpr {
        PyExpr(map_typed!(self.0.clone(), |e| e.latest()))
    }

    fn __and__<'py>(&self, py: Python<'py>, other: ExprOrFilter) -> PyResult<Bound<'py, PyAny>> {
        self.combine(py, other, true)
    }

    fn __or__<'py>(&self, py: Python<'py>, other: ExprOrFilter) -> PyResult<Bound<'py, PyAny>> {
        self.combine(py, other, false)
    }

    fn __invert__(&self) -> PyExpr {
        PyExpr(map_typed!(self.0.clone(), |e| Expr::Not(Box::new(e))))
    }

    /// The Python expression that builds this one, module-qualified, so `eval`
    /// rebuilds it after `import raphtory`.
    fn __repr__(&self) -> String {
        self.0.repr()
    }
}

#[pymethods]
impl PyPropertyExpr {
    /// Switches from the property's latest value to its full history, a list
    /// that the aggregates (`sum`, `avg`, `min`, `max`, ...) reduce and that a
    /// comparison tests element by element, for `any()` / `all()` to collapse.
    ///
    /// Returns:
    ///     filter.Expr: The property's history, to aggregate or to qualify with `any()` or `all()`.
    fn temporal(&self) -> PyExpr {
        PyExpr(self.0.temporal())
    }

    fn __repr__(&self) -> String {
        self.0.latest().repr()
    }
}

/// A node filter scoped to a view.
///
/// Obtained from the view methods on `Node` (`Node.window(...)`,
/// `Node.latest()`, ...); its field and property methods evaluate within that
/// view, and its own view methods narrow it further.
#[pyclass(frozen, name = "NodeFilter", module = "raphtory.filter")]
pub struct PyNodeFilter(pub(crate) Chain<NodeLeaf>);

impl PyNodeFilter {
    pub(crate) fn root() -> Self {
        PyNodeFilter(NodeFilter.into())
    }
}

#[pymethods]
impl PyNodeFilter {
    fn __repr__(&self) -> String {
        repr::factory("Node", self.0.views())
    }

    /// Selects the node ID field for filtering.
    ///
    /// Returns:
    ///     filter.Expr: The field, to compare with a value.
    fn id(&self) -> PyExpr {
        PyExpr(self.0.clone().id().into())
    }

    /// Selects the node name field for filtering.
    ///
    /// Returns:
    ///     filter.Expr: The field, to compare with a value.
    fn name(&self) -> PyExpr {
        PyExpr(self.0.clone().name().into())
    }

    /// Selects the node type field for filtering. A node created without a
    /// type has none: `is_none()` matches it, and a value comparison does not.
    ///
    /// Returns:
    ///     filter.Expr: The field, to compare with a value.
    fn node_type(&self) -> PyExpr {
        PyExpr(self.0.clone().node_type().into())
    }

    /// Selects incoming node degree for filtering.
    ///
    /// Returns:
    ///     filter.Expr: The field, to compare with a value.
    fn in_degree(&self) -> PyExpr {
        PyExpr(self.0.clone().in_degree().into())
    }

    /// Selects total node degree for filtering.
    ///
    /// Returns:
    ///     filter.Expr: The field, to compare with a value.
    fn degree(&self) -> PyExpr {
        PyExpr(self.0.clone().degree().into())
    }

    /// Selects outgoing node degree for filtering.
    ///
    /// Returns:
    ///     filter.Expr: The field, to compare with a value.
    fn out_degree(&self) -> PyExpr {
        PyExpr(self.0.clone().out_degree().into())
    }

    /// Filters a node property by name.
    ///
    /// Reads the property's latest value; `temporal()` switches to its history.
    ///
    /// Arguments:
    ///     name (str): Property key.
    ///
    /// Returns:
    ///     filter.PropertyExpr: The property, to compare with a value or qualify with `temporal()`.
    fn property(&self, name: String) -> PyPropertyExpr {
        self.0.clone().property(name).into()
    }

    /// Filters a node metadata field by name.
    ///
    /// Metadata is shared across all temporal versions of a node.
    ///
    /// Arguments:
    ///     name (str): Metadata key.
    ///
    /// Returns:
    ///     filter.Expr: The metadata field, to compare with a value.
    fn metadata(&self, name: String) -> PyExpr {
        PyExpr(self.0.clone().metadata(name).into())
    }

    /// Restricts node evaluation to the given time window.
    ///
    /// The window is inclusive of `start` and exclusive of `end`.
    ///
    /// Arguments:
    ///     start (TimeInput): Start time.
    ///     end (TimeInput): End time.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn window(&self, start: EventTime, end: EventTime) -> PyNodeFilter {
        Self(self.0.clone().window(start, end))
    }

    /// Restricts node evaluation to a single point in time.
    ///
    /// Arguments:
    ///     time (TimeInput): Event time.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn at(&self, time: EventTime) -> PyNodeFilter {
        Self(self.0.clone().at(time))
    }

    /// Restricts node evaluation to times strictly after the given time.
    ///
    /// Arguments:
    ///     time (TimeInput): Lower time bound.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn after(&self, time: EventTime) -> PyNodeFilter {
        Self(self.0.clone().after(time))
    }

    /// Restricts node evaluation to times strictly before the given time.
    ///
    /// Arguments:
    ///     time (TimeInput): Upper time bound.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn before(&self, time: EventTime) -> PyNodeFilter {
        Self(self.0.clone().before(time))
    }

    /// Evaluates filters at the graph's latest time, as `GraphView.latest()`
    /// does: a node whose last update is earlier has no value there. For each
    /// node's own last value, use `snapshot_latest()`.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn latest(&self) -> PyNodeFilter {
        Self(self.0.clone().latest())
    }

    /// Evaluates filters against a snapshot of the graph at a given time.
    ///
    /// Arguments:
    ///     time (TimeInput): Snapshot time.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn snapshot_at(&self, time: EventTime) -> PyNodeFilter {
        Self(self.0.clone().snapshot_at(time))
    }

    /// Evaluates filters against the most recent snapshot of the graph.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn snapshot_latest(&self) -> PyNodeFilter {
        Self(self.0.clone().snapshot_latest())
    }

    /// Reads through a view of the given layer.
    ///
    /// Arguments:
    ///     layer (str): Layer name.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn layer(&self, layer: String) -> PyNodeFilter {
        Self(self.0.clone().layers(layer))
    }

    /// Restricts evaluation to nodes belonging to any of the given layers.
    ///
    /// Arguments:
    ///     layers (list[str]): Layer names.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn layers(&self, layers: FromIterable<String>) -> PyNodeFilter {
        Self(self.0.clone().layers(Vec::<String>::from(layers)))
    }

    /// Reads through a view of the default layer only.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn default_layer(&self) -> PyNodeFilter {
        Self(self.0.clone().default_layer())
    }

    /// Reads through a view of every layer except the given one.
    ///
    /// Arguments:
    ///     layer (str): Layer name.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn exclude_layer(&self, layer: String) -> PyNodeFilter {
        Self(self.0.clone().exclude_layers(layer))
    }

    /// Reads through a view of every layer except the given ones.
    ///
    /// Arguments:
    ///     layers (list[str]): Layer names.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn exclude_layers(&self, layers: FromIterable<String>) -> PyNodeFilter {
        Self(self.0.clone().exclude_layers(Vec::<String>::from(layers)))
    }

    /// Reads through a view of the given layers.
    ///
    /// A layer name the graph does not have is ignored, where `layers` raises.
    ///
    /// Arguments:
    ///     layers (list[str]): Layer names.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn valid_layers(&self, layers: FromIterable<String>) -> PyNodeFilter {
        Self(self.0.clone().valid_layers(Vec::<String>::from(layers)))
    }

    /// Reads through a view of every layer except the given ones.
    ///
    /// A layer name the graph does not have is ignored, where `exclude_layers` raises.
    ///
    /// Arguments:
    ///     layers (list[str]): Layer names.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn exclude_valid_layers(&self, layers: FromIterable<String>) -> PyNodeFilter {
        Self(
            self.0
                .clone()
                .exclude_valid_layers(Vec::<String>::from(layers)),
        )
    }

    /// Moves the start of the current window to `start` when that is later.
    ///
    /// The window only ever narrows: a start before the current one changes nothing.
    ///
    /// Arguments:
    ///     start (TimeInput): New start time.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn shrink_start(&self, start: EventTime) -> PyNodeFilter {
        Self(self.0.clone().shrink_start(start))
    }

    /// Moves the end of the current window to `end` when that is earlier.
    ///
    /// The window only ever narrows: an end after the current one changes nothing.
    ///
    /// Arguments:
    ///     end (TimeInput): New end time.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn shrink_end(&self, end: EventTime) -> PyNodeFilter {
        Self(self.0.clone().shrink_end(end))
    }

    /// Reads through a view of every node except the given ones, with their edges.
    ///
    /// An id the view does not hold changes nothing.
    ///
    /// Arguments:
    ///     nodes (list[str | int]): Node ids or names.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn exclude_nodes(&self, nodes: FromIterable<GID>) -> PyNodeFilter {
        Self(self.0.clone().exclude_nodes(nodes))
    }

    /// Reads through a view of the given nodes and the edges between them.
    ///
    /// An id the view does not hold is skipped.
    ///
    /// Arguments:
    ///     nodes (list[str | int]): Node ids or names.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn subgraph(&self, nodes: FromIterable<GID>) -> PyNodeFilter {
        Self(self.0.clone().subgraph(nodes))
    }

    /// Reads through a view of the nodes of the given types and the edges between them.
    ///
    /// Arguments:
    ///     node_types (list[str]): Node types.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn subgraph_node_types(&self, node_types: FromIterable<String>) -> PyNodeFilter {
        Self(self.0.clone().subgraph_node_types(node_types))
    }

    /// Reads through a view of the edges that are valid in the current view.
    ///
    /// On a persistent graph an edge is valid when its last update is an addition;
    /// on an event graph when it has at least one addition. A node with no update of its own
    /// leaves the view with its last valid edge.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    fn valid(&self) -> PyNodeFilter {
        Self(self.0.clone().valid())
    }

    /// Matches nodes that have at least one event in the current view.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn is_active(&self) -> PyExpr {
        PyExpr(self.0.clone().is_active().into())
    }

    /// Matches nodes that exist in the views written before it.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    fn exists(&self) -> PyExpr {
        PyExpr(self.0.clone().exists().into())
    }

    /// Build a node filter from a boolean column of an existing node-state result.
    ///
    /// Arguments:
    ///     state (OutputNodeState): A pre-computed node state (e.g. from an algorithm).
    ///     col (str): Name of the boolean column on `state` whose values determine inclusion.
    ///
    /// Returns:
    ///     filter.FilterExpr: The node filter.
    fn by_state_column(&self, state: &PyOutputNodeState, col: String) -> PyResult<PyFilterExpr> {
        let filter = NodeFilter::by_column(&state.inner, &col)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(PyFilterExpr(filter))
    }
}

/// Entry point for constructing node filter expressions.
///
/// Every method is static: `Node.property("age") > 30` selects nodes
/// directly, and the view methods (`window`, `latest`, `layer`, ...) return a
/// `NodeFilter` scoped to that view for further chaining.
#[pyclass(frozen, name = "Node", module = "raphtory.filter")]
pub struct PyNode;

#[pymethods]
impl PyNode {
    /// Selects the node ID field for filtering.
    ///
    /// Returns:
    ///     filter.Expr: The field, to compare with a value.
    #[staticmethod]
    fn id() -> PyExpr {
        PyNodeFilter::root().id()
    }

    /// Selects the node name field for filtering.
    ///
    /// Returns:
    ///     filter.Expr: The field, to compare with a value.
    #[staticmethod]
    fn name() -> PyExpr {
        PyNodeFilter::root().name()
    }

    /// Selects the node type field for filtering. A node created without a
    /// type has none: `is_none()` matches it, and a value comparison does not.
    ///
    /// Returns:
    ///     filter.Expr: The field, to compare with a value.
    #[staticmethod]
    fn node_type() -> PyExpr {
        PyNodeFilter::root().node_type()
    }

    /// Selects incoming node degree for filtering.
    ///
    /// Returns:
    ///     filter.Expr: The field, to compare with a value.
    #[staticmethod]
    fn in_degree() -> PyExpr {
        PyNodeFilter::root().in_degree()
    }

    /// Selects total node degree for filtering.
    ///
    /// Returns:
    ///     filter.Expr: The field, to compare with a value.
    #[staticmethod]
    fn degree() -> PyExpr {
        PyNodeFilter::root().degree()
    }

    /// Selects outgoing node degree for filtering.
    ///
    /// Returns:
    ///     filter.Expr: The field, to compare with a value.
    #[staticmethod]
    fn out_degree() -> PyExpr {
        PyNodeFilter::root().out_degree()
    }

    /// Filters a node property by name.
    ///
    /// Reads the property's latest value; `temporal()` switches to its history.
    ///
    /// Arguments:
    ///     name (str): Property key.
    ///
    /// Returns:
    ///     filter.PropertyExpr: The property, to compare with a value or qualify with `temporal()`.
    #[staticmethod]
    fn property(name: String) -> PyPropertyExpr {
        PyNodeFilter::root().property(name)
    }

    /// Filters a node metadata field by name.
    ///
    /// Metadata is shared across all temporal versions of a node.
    ///
    /// Arguments:
    ///     name (str): Metadata key.
    ///
    /// Returns:
    ///     filter.Expr: The metadata field, to compare with a value.
    #[staticmethod]
    fn metadata(name: String) -> PyExpr {
        PyNodeFilter::root().metadata(name)
    }

    /// Restricts node evaluation to the given time window.
    ///
    /// The window is inclusive of `start` and exclusive of `end`.
    ///
    /// Arguments:
    ///     start (TimeInput): Start time.
    ///     end (TimeInput): End time.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn window(start: EventTime, end: EventTime) -> PyNodeFilter {
        PyNodeFilter::root().window(start, end)
    }

    /// Restricts node evaluation to a single point in time.
    ///
    /// Arguments:
    ///     time (TimeInput): Event time.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn at(time: EventTime) -> PyNodeFilter {
        PyNodeFilter::root().at(time)
    }

    /// Restricts node evaluation to times strictly after the given time.
    ///
    /// Arguments:
    ///     time (TimeInput): Lower time bound.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn after(time: EventTime) -> PyNodeFilter {
        PyNodeFilter::root().after(time)
    }

    /// Restricts node evaluation to times strictly before the given time.
    ///
    /// Arguments:
    ///     time (TimeInput): Upper time bound.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn before(time: EventTime) -> PyNodeFilter {
        PyNodeFilter::root().before(time)
    }

    /// Evaluates filters at the graph's latest time, as `GraphView.latest()`
    /// does: a node whose last update is earlier has no value there. For each
    /// node's own last value, use `snapshot_latest()`.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn latest() -> PyNodeFilter {
        PyNodeFilter::root().latest()
    }

    /// Evaluates filters against a snapshot of the graph at a given time.
    ///
    /// Arguments:
    ///     time (TimeInput): Snapshot time.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn snapshot_at(time: EventTime) -> PyNodeFilter {
        PyNodeFilter::root().snapshot_at(time)
    }

    /// Evaluates filters against the most recent snapshot of the graph.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn snapshot_latest() -> PyNodeFilter {
        PyNodeFilter::root().snapshot_latest()
    }

    /// Reads through a view of the given layer.
    ///
    /// Arguments:
    ///     layer (str): Layer name.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn layer(layer: String) -> PyNodeFilter {
        PyNodeFilter::root().layer(layer)
    }

    /// Restricts evaluation to nodes belonging to any of the given layers.
    ///
    /// Arguments:
    ///     layers (list[str]): Layer names.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn layers(layers: FromIterable<String>) -> PyNodeFilter {
        PyNodeFilter::root().layers(layers)
    }

    /// Reads through a view of the default layer only.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn default_layer() -> PyNodeFilter {
        PyNodeFilter::root().default_layer()
    }

    /// Reads through a view of every layer except the given one.
    ///
    /// Arguments:
    ///     layer (str): Layer name.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn exclude_layer(layer: String) -> PyNodeFilter {
        PyNodeFilter::root().exclude_layer(layer)
    }

    /// Reads through a view of every layer except the given ones.
    ///
    /// Arguments:
    ///     layers (list[str]): Layer names.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn exclude_layers(layers: FromIterable<String>) -> PyNodeFilter {
        PyNodeFilter::root().exclude_layers(layers)
    }

    /// Reads through a view of the given layers.
    ///
    /// A layer name the graph does not have is ignored, where `layers` raises.
    ///
    /// Arguments:
    ///     layers (list[str]): Layer names.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn valid_layers(layers: FromIterable<String>) -> PyNodeFilter {
        PyNodeFilter::root().valid_layers(layers)
    }

    /// Reads through a view of every layer except the given ones.
    ///
    /// A layer name the graph does not have is ignored, where `exclude_layers` raises.
    ///
    /// Arguments:
    ///     layers (list[str]): Layer names.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn exclude_valid_layers(layers: FromIterable<String>) -> PyNodeFilter {
        PyNodeFilter::root().exclude_valid_layers(layers)
    }

    /// Moves the start of the current window to `start` when that is later.
    ///
    /// The window only ever narrows: a start before the current one changes nothing.
    ///
    /// Arguments:
    ///     start (TimeInput): New start time.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn shrink_start(start: EventTime) -> PyNodeFilter {
        PyNodeFilter::root().shrink_start(start)
    }

    /// Moves the end of the current window to `end` when that is earlier.
    ///
    /// The window only ever narrows: an end after the current one changes nothing.
    ///
    /// Arguments:
    ///     end (TimeInput): New end time.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn shrink_end(end: EventTime) -> PyNodeFilter {
        PyNodeFilter::root().shrink_end(end)
    }

    /// Reads through a view of every node except the given ones, with their edges.
    ///
    /// An id the view does not hold changes nothing.
    ///
    /// Arguments:
    ///     nodes (list[str | int]): Node ids or names.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn exclude_nodes(nodes: FromIterable<GID>) -> PyNodeFilter {
        PyNodeFilter::root().exclude_nodes(nodes)
    }

    /// Reads through a view of the given nodes and the edges between them.
    ///
    /// An id the view does not hold is skipped.
    ///
    /// Arguments:
    ///     nodes (list[str | int]): Node ids or names.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn subgraph(nodes: FromIterable<GID>) -> PyNodeFilter {
        PyNodeFilter::root().subgraph(nodes)
    }

    /// Reads through a view of the nodes of the given types and the edges between them.
    ///
    /// Arguments:
    ///     node_types (list[str]): Node types.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn subgraph_node_types(node_types: FromIterable<String>) -> PyNodeFilter {
        PyNodeFilter::root().subgraph_node_types(node_types)
    }

    /// Reads through a view of the edges that are valid in the current view.
    ///
    /// On a persistent graph an edge is valid when its last update is an addition;
    /// on an event graph when it has at least one addition. A node with no update of its own
    /// leaves the view with its last valid edge.
    ///
    /// Returns:
    ///     filter.NodeFilter: The filter builder, scoped to that view.
    #[staticmethod]
    fn valid() -> PyNodeFilter {
        PyNodeFilter::root().valid()
    }

    /// Matches nodes that have at least one event in the current view.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    #[staticmethod]
    fn is_active() -> PyExpr {
        PyNodeFilter::root().is_active()
    }

    /// Matches nodes that exist in the graph the filter is applied to.
    ///
    /// Returns:
    ///     filter.Expr: A filter expression, which combines with others using `&`, `|` and `~`.
    #[staticmethod]
    fn exists() -> PyExpr {
        PyNodeFilter::root().exists()
    }

    /// Build a node filter from a boolean column of an existing node-state result.
    ///
    /// Arguments:
    ///     state (OutputNodeState): A pre-computed node state (e.g. from an algorithm).
    ///     col (str): Name of the boolean column on `state` whose values determine inclusion.
    ///
    /// Returns:
    ///     filter.FilterExpr: The node filter.
    #[staticmethod]
    fn by_state_column(state: &PyOutputNodeState, col: String) -> PyResult<PyFilterExpr> {
        PyNodeFilter::root().by_state_column(state, col)
    }
}
