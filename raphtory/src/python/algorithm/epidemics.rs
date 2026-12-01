use crate::{
    algorithms::dynamics::temporal::epidemics::{
        Infected, IntoSeeds, Number, Probability, SeedError,
    },
    core::entities::VID,
    db::api::view::StaticGraphViewOps,
    python::{
        types::repr::{Repr, StructReprBuilder},
        utils::PyNodeRef,
    },
};
use pyo3::{
    prelude::*,
    types::{PyFloat, PyInt},
};
use rand::Rng;
use raphtory_api::python::error::adapt_err_value;

impl Repr for Infected {
    fn repr(&self) -> String {
        StructReprBuilder::new("Infected")
            .add_field("infected", self.infected)
            .add_field("active", self.active)
            .add_field("recovered", self.recovered)
            .finish()
    }
}

/// The infection, activation and recovery times of a node in an SEIR simulation
#[pyclass(name = "Infected", frozen, module = "raphtory.algorithms")]
pub struct PyInfected {
    inner: Infected,
}

#[pymethods]
impl PyInfected {
    /// The timestamp at which the node was infected
    ///
    /// Returns:
    ///     int: The timestamp.
    #[getter]
    fn infected(&self) -> i64 {
        self.inner.infected
    }

    /// The timestamp at which the infected node started spreading the infection
    ///
    /// Returns:
    ///     int: The timestamp.
    #[getter]
    fn active(&self) -> i64 {
        self.inner.active
    }

    /// The timestamp at which the infected node stopped spreading the infection
    ///
    /// Returns:
    ///     int: The timestamp.
    #[getter]
    fn recovered(&self) -> i64 {
        self.inner.recovered
    }

    fn __repr__(&self) -> String {
        self.inner.repr()
    }
}

impl<'py> IntoPyObject<'py> for Infected {
    type Target = PyInfected;
    type Output = Bound<'py, Self::Target>;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyInfected { inner: self }.into_pyobject(py)
    }
}

impl<'py> FromPyObject<'_, 'py> for Infected {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        let res = ob.cast::<PyInfected>()?;
        Ok(res.get().inner)
    }
}

pub enum PySeed {
    List(Vec<PyNodeRef>),
    Number(usize),
    Probability(f64),
}

impl<'py> FromPyObject<'_, 'py> for PySeed {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        let res = if ob.is_instance_of::<PyInt>() {
            Self::Number(ob.extract()?)
        } else if ob.is_instance_of::<PyFloat>() {
            Self::Probability(ob.extract()?)
        } else {
            Self::List(ob.extract()?)
        };
        Ok(res)
    }
}

impl IntoSeeds for PySeed {
    fn into_initial_list<G: StaticGraphViewOps, R: Rng + ?Sized>(
        self,
        graph: &G,
        rng: &mut R,
    ) -> Result<Vec<VID>, SeedError> {
        match self {
            PySeed::List(v) => v.into_initial_list(graph, rng),
            PySeed::Number(v) => Number(v).into_initial_list(graph, rng),
            PySeed::Probability(p) => Probability::try_from(p)?.into_initial_list(graph, rng),
        }
    }
}
impl From<SeedError> for PyErr {
    fn from(value: SeedError) -> Self {
        adapt_err_value(&value)
    }
}
