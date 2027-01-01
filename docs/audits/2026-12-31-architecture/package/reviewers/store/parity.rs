use arrow_array::{Int64Array, RecordBatch};
use std::sync::Arc;

#[test]
fn debug_comparison_detects_an_interior_row_mismatch() {
    let mut values = vec![1i64; 20000];
    let a =
        RecordBatch::try_from_iter(vec![("i", Arc::new(Int64Array::from(values.clone())) as arrow_array::ArrayRef)])
            .unwrap();
    values[10000] = 2;
    let b =
        RecordBatch::try_from_iter(vec![("i", Arc::new(Int64Array::from(values)) as arrow_array::ArrayRef)]).unwrap();
    assert_ne!(a, b);
    let looks_equal = format!("{:?}", a.columns()) == format!("{:?}", b.columns());
    eprintln!("Unequal 20,000-row batches have equal Debug output = {looks_equal}");
    assert!(!looks_equal, "Debug comparison missed an altered middle row");
}
