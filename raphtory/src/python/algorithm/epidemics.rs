use crate::{
    algorithms::dynamics::temporal::epidemics::{IntoSeeds, Number, Probability, SeedError},
    core::entities::VID,
    db::api::view::StaticGraphViewOps,
    python::utils::PyNodeRef,
};
use pyo3::{
    prelude::*,
    types::{PyFloat, PyInt},
};
use rand::Rng;
use raphtory_api::python::error::adapt_err_value;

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
