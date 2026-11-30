use super::props::{make_props, prop_type};
use proptest::{collection, prelude::*};
use raphtory_api::core::entities::properties::prop::Prop;
use std::ops::Range;

/// Named property values, as passed to an addition.
pub type PropList = Vec<(String, Prop)>;

pub type PropsFixture = (Vec<(i64, PropList)>, PropList);

pub fn make_props_strat(num_props: Range<usize>) -> impl Strategy<Value = PropsFixture> {
    let schema = collection::hash_map(
        (0i32..10).prop_map(|i| i.to_string()),
        prop_type(),
        num_props.clone(),
    );

    schema.prop_flat_map(move |schema| {
        let (t_props, c_props) = make_props(&schema);
        let temp_props = collection::vec((0i64..1000, t_props), num_props.clone());

        temp_props.prop_flat_map(move |temp_props| {
            c_props
                .clone()
                .prop_map(move |const_props| (temp_props.clone(), const_props))
        })
    })
}
